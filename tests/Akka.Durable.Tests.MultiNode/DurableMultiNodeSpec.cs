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
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

[assembly: TestFramework(typeof(MultiNodeTestFramework))]

namespace Akka.Durable.Tests.MultiNode;

/// <summary>Three nodes that host durable work, and one that only watches it and controls the test.</summary>
public class DurableMultiNodeConfig : MultiNodeConfig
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
        TestTransport = true;
    }

    // MultiNodeConfig merges its own config, but keeps the result internal. Hosting needs it here.
    // The multinode base turns split-brain handling off; a real cluster has it on, with these defaults.
    public Config SystemConfig => ConfigurationFactory.ParseString("""
            akka.loglevel = INFO
            akka.actor.provider = cluster
            akka.cluster.downing-provider-class = "Akka.Cluster.SBR.SplitBrainResolverProvider, Akka.Cluster"
            akka.remote.dot-netty.tcp.applied-adapters = [trttl, gremlin]
            akka.remote.artery.advanced.test-mode = on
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
    private readonly CancellationTokenSource _limit = new(TimeSpan.FromMinutes(3));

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
        await EnterBarrierAsync("shared-directory-ready");

        await RunOnAsync(async () =>
        {
            await _node.Host.StartAsync(Ct);
            await Cluster.JoinAsync(GetAddress(Config.First), Ct);
        }, Config.First);
        await EnterBarrierAsync("first-joined");

        await RunOnAsync(async () =>
        {
            await _node.Host.StartAsync(Ct);
            await Cluster.JoinAsync(GetAddress(Config.First), Ct);
        }, Config.Second, Config.Third, Config.Controller);
        await AwaitMembersUpAsync(Roles.Count, timeout: TimeSpan.FromSeconds(30));
        // GetAddress keeps what it finds. Ask now: the test conductor forgets a node that it stopped.
        foreach (var role in Roles) GetAddress(role);
        await EnterBarrierAsync("cluster-up");
    }

    protected StepWorkflowRunRef<PaymentStep, NoMessage, Paid> Run(string id) =>
        PaymentWorkflow.Definition.Ref(Sys, new WorkflowId(id));

    protected async Task<int> ReceiptsFor(string run) =>
        (await _node.Host.Services.GetRequiredService<IDurableEntityRefs<Book, Ledger, ReceiptAdded>>()
            .Get(new EntityId(run)).GetStateAsync(Ct)).State.Receipts;

    /// <summary>The worker that made the first service call. Every node can ask.</summary>
    protected async Task<RoleName> FirstCaller()
    {
        while (true)
        {
            if (Cards.ReadCalls() is [var first, ..]) return Roles.Single(role => role.Name == first.Node);
            await Task.Delay(100, Ct);
        }
    }

    protected async Task AwaitRemoved(RoleName node)
    {
        var address = GetAddress(node);
        while (Cluster.State.Members.Any(member => member.Address == address)) await Task.Delay(200, Ct);
    }

    private sealed class TestNode
    {
        private readonly DirectoryInfo _shared;

        public TestNode(DurableMultiNodeConfig config, Type spec)
        {
            // The runner gives every node of one run the same listen port, and starts the nodes on one machine.
            _shared = new(Path.Combine(Path.GetTempPath(), "durable-multinode",
                $"{spec.Name}-{CommandLine.GetInt32("multinode.listen-port")}"));
            Cards = new CardService(config.Myself.Name, _shared);
            var database = $"Data Source={Path.Combine(_shared.FullName, "durable.db")}";
            var worker = config.Workers.Contains(config.Myself);
            var sharding = new ShardedHosting { Role = DurableMultiNodeConfig.DurableRole };

            Host = new HostBuilder().ConfigureServices(services =>
            {
                services.AddDurableEntities();
                services.AddSingleton(Cards);
                services.AddAkka(spec.Name, builder => builder
                    .AddHocon(config.SystemConfig, HoconAddMode.Prepend)
                    .WithClustering(new ClusterOptions { Roles = worker ? [DurableMultiNodeConfig.DurableRole] : ["observer"] })
                    .WithSqlPersistence(connectionString: database, providerName: ProviderName.SQLiteMS)
                    .WithReminders(DurableMultiNodeConfig.DurableRole, reminders => reminders.WithSqliteStorage(database, autoInitialize: true))
                    .WithCustomSerializer(PaymentSerializer.CreateSerializerDetails)
                    .WithDurableEntity(LedgerEntity.Definition, sharding)
                    .WithStepWorkflow(PaymentWorkflow.Definition, sharding));
            }).Build();
            System = Host.Services.GetRequiredService<ActorSystem>();
        }

        public IHost Host { get; }
        public ActorSystem System { get; }
        public CardService Cards { get; }

        public void ResetShared()
        {
            if (_shared.Exists) _shared.Delete(recursive: true);
            _shared.Create();
        }
    }
}
