using System.Collections.Immutable;
using Akka.Actor;
using Akka.Cluster.Hosting;
using Akka.Cluster.TestKit;
using Akka.Configuration;
using Akka.Hosting;
using Akka.MultiNode.TestAdapter;
using Akka.Persistence.Sql.Hosting;
using Akka.Reminders;
using Akka.Reminders.Sqlite.Hosting;
using Akka.Remote.TestKit;
using LinqToDB;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

[assembly: TestFramework(typeof(MultiNodeTestFramework))]

namespace Akka.Durable.Tests.MultiNode;

/// <summary>Three nodes that host durable work, and one that only watches it and controls the test.</summary>
public sealed class DurableMultiNodeConfig : MultiNodeConfig
{
    public const string DurableRole = "durable";

    public RoleName Controller { get; }
    public RoleName First { get; }
    public RoleName Second { get; }
    public RoleName Third { get; }

    public RoleName[] Workers => [First, Second, Third];

    public DurableMultiNodeConfig()
    {
        Controller = Role("controller");
        First = Role("first");
        Second = Role("second");
        Third = Role("third");
    }

    // MultiNodeConfig merges its own config, but keeps the result internal. Hosting needs it here.
    // The multinode base turns split-brain handling off; a real cluster has it on, with these defaults.
    public Config SystemConfig => ConfigurationFactory.ParseString("""
            akka.loglevel = INFO
            # A node that has nothing to do waits here until the others are done.
            akka.testconductor.barrier-timeout = 4m
            akka.actor.provider = cluster
            akka.cluster.downing-provider-class = "Akka.Cluster.SBR.SplitBrainResolverProvider, Akka.Cluster"
            """)
        .WithFallback(MultiNodeSpec.NodeConfig)
        .WithFallback(MultiNodeSpec.BaseConfig);
}

/// <summary>
/// Hosts the payment workflow and the ledger as an application does: Akka.Hosting, cluster sharding, and one SQL database
/// that holds the journal and the reminders for every node.
/// </summary>
public abstract class DurableMultiNodeSpec : MultiNodeClusterSpec
{
    private readonly TestNode _node;
    private static readonly TimeSpan Limit = TimeSpan.FromMinutes(3);
    private readonly CancellationTokenSource _limit = new(Limit);
    private ImmutableDictionary<RoleName, Address> _addresses = ImmutableDictionary<RoleName, Address>.Empty;

    protected DurableMultiNodeSpec(DurableMultiNodeConfig config, Type type) : this(config, new TestNode(config, type)) { }

    private DurableMultiNodeSpec(DurableMultiNodeConfig config, TestNode node)
        : base(config.Myself, node.System, config.Roles, _ => [])
    {
        Config = config;
        _node = node;
    }

    protected DurableMultiNodeConfig Config { get; }
    protected CardService Cards => _node.Cards;

    /// <summary>Ends every wait of the test before the runner kills the nodes, so a failure names the wait that hung.</summary>
    protected CancellationToken Ct => _limit.Token;

    /// <summary>The first worker joins before the others, so it is the oldest and runs the reminder scheduler.</summary>
    protected async Task StartCluster()
    {
        // The controller empties the shared directory before any node opens a file in it.
        if (Myself == Config.Controller) _node.ResetShared();
        await EnterBarrierAsync(Ct, "shared-directory-ready");

        // Ask for every address now: the test conductor forgets a node that it stopped.
        foreach (var role in Roles) _addresses = _addresses.Add(role, (await NodeAsync(role, Ct)).Address);

        await RunOnAsync(async () =>
        {
            await _node.Host.StartAsync(Ct);
            await Cluster.JoinAsync(AddressOf(Config.First), Ct);
        }, Config.First);
        await EnterBarrierAsync(Ct, "first-joined");

        await RunOnAsync(async () =>
        {
            await _node.Host.StartAsync(Ct);
            await Cluster.JoinAsync(AddressOf(Config.First), Ct);
        }, Config.Second, Config.Third, Config.Controller);
        await AwaitMembersUpAsync(Roles.Count, timeout: TimeSpan.FromSeconds(30), cancellationToken: Ct);
        await EnterBarrierAsync(Ct, "cluster-up");
    }

    protected StepWorkflowRunRef<PaymentStep, NoMessage, Paid> Run(string id) =>
        PaymentWorkflow.Definition.Ref(Sys, new WorkflowId(id));

    protected async Task<ImmutableArray<string>> Receipts(string ledger) =>
        (await _node.Host.Services.GetRequiredService<IDurableEntityRefs<Book, Ledger, ReceiptAdded>>()
            .Get(new EntityId(ledger)).GetStateAsync(Ct)).State.Receipts;

    /// <summary>Waits for service calls that satisfy <paramref name="until"/>. Every node can ask.</summary>
    protected async Task<Call[]> AwaitCalls(Func<Call[], bool> until)
    {
        Call[] calls = [];
        await AwaitConditionAsync(async () => until(calls = await Cards.ReadCalls(Ct)), Limit, TimeSpan.FromMilliseconds(100),
            "The expected service calls were not made.", Ct);
        return calls;
    }

    protected Address AddressOf(RoleName role) => _addresses[role];

    protected RoleName RoleNamed(string name) => Roles.Single(role => role.Name == name);

    /// <summary>The journal's records of one run: the sequence number, and which actor instance wrote it.</summary>
    protected async Task<(long Sequence, string Writer)[]> Journal(string run)
    {
        await using var connection = new SqliteConnection(_node.Database);
        await connection.OpenAsync(Ct);
        var command = connection.CreateCommand();
        command.CommandText = "SELECT sequence_number, writer_uuid FROM journal WHERE persistence_id = $id ORDER BY ordering";
        command.Parameters.AddWithValue("$id", $"step-workflow|{PaymentWorkflow.Definition.Name.Value}|{run}");
        var records = new List<(long, string)>();
        await using var reader = await command.ExecuteReaderAsync(Ct);
        while (await reader.ReadAsync(Ct)) records.Add((reader.GetInt64(0), reader.IsDBNull(1) ? "" : reader.GetString(1)[..6]));
        return [.. records];
    }

    protected Task AwaitRemoved(RoleName node) =>
        AwaitConditionAsync(() => Cluster.State.Members.All(member => member.Address != AddressOf(node)), Limit,
            TimeSpan.FromMilliseconds(200), $"The cluster did not remove {node.Name}.", Ct);

    private sealed class TestNode
    {
        private readonly DirectoryInfo _shared;

        public TestNode(DurableMultiNodeConfig config, Type spec)
        {
            // The runner gives every node of one run the same listen port, and starts the nodes on one machine.
            _shared = new(Path.Combine(Path.GetTempPath(), "durable-multinode",
                $"{spec.Name}-{CommandLine.GetInt32("multinode.listen-port")}"));
            Cards = new CardService(config.Myself.Name, _shared);
            Database = $"Data Source={Path.Combine(_shared.FullName, "durable.db")}";
            var worker = config.Workers.Contains(config.Myself);
            var sharding = new ShardedHosting { Role = DurableMultiNodeConfig.DurableRole };

            Host = new HostBuilder().ConfigureServices(services =>
            {
                services.AddDurableEntities();
                services.AddSingleton(Cards);
                services.AddAkka(spec.Name, builder => builder
                    .AddHocon(config.SystemConfig, HoconAddMode.Prepend)
                    .WithClustering(new ClusterOptions { Roles = worker ? [DurableMultiNodeConfig.DurableRole] : ["observer"] })
                    .WithSqlPersistence(connectionString: Database, providerName: ProviderName.SQLiteMS)
                    .WithReminders(DurableMultiNodeConfig.DurableRole, reminders => reminders.WithSqliteStorage(Database, autoInitialize: true))
                    .WithCustomSerializer(PaymentSerializer.CreateSerializerDetails)
                    .WithDurableEntity(LedgerEntity.Definition, sharding)
                    .WithStepWorkflow(PaymentWorkflow.Definition, sharding));
            }).Build();
            System = Host.Services.GetRequiredService<ActorSystem>();
        }

        public IHost Host { get; }
        public ActorSystem System { get; }
        public CardService Cards { get; }
        public string Database { get; }

        public void ResetShared()
        {
            if (_shared.Exists) _shared.Delete(recursive: true);
            _shared.Create();
        }
    }
}
