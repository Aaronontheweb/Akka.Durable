using Akka.Serialization.V2;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Akka.Persistence.Sql.Hosting;
using Akka.Reminders;
using LinqToDB;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using CounterContext = Akka.Durable.DecisionContext<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;

namespace Akka.Durable.Tests.Hosting;

/// <summary>
/// Events and snapshots written to a real journal (Akka.Persistence.Sql on SQLite) and recovered by a new
/// ActorSystem: every value is serialized to bytes by its registered serializer and read back.
/// </summary>
[AkkaSerializable(Manifest = "counter-read-enum-v1")]
public sealed record ReadEnum(
    [property: AkkaField(0)] SqlJournalRoundTripSpecs.EnumMode Mode,
    [property: AkkaField(1)] SqlJournalRoundTripSpecs.EnumMode Context) : ICounterProtocol;

[AkkaSerializable(Manifest = "counter-enum-read-v1")]
public sealed record EnumRead([property: AkkaField(0)] int Value) : ICounterProtocol;

public sealed class SqlJournalRoundTripSpecs : IDisposable
{
    private readonly string _databasePath = Path.Combine(Path.GetTempPath(), $"akka-durable-{Guid.NewGuid():N}.db");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static CancellationToken AskTimeout()
    {
        var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(TimeSpan.FromSeconds(30));
        return cts.Token;
    }

    private async Task<IHost> StartHost(EntityDefinition<CounterState, CounterCommand, CounterEvent> definition,
        EnumService? service = null)
    {
        var host = new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddDurableEntities().AddCounterServices();
                if (service is not null) services.AddSingleton(service);
                services.AddAkka("sql-round-trip", builder => builder
                    .WithSqlPersistence(
                        connectionString: $"Data Source={_databasePath}",
                        providerName: ProviderName.SQLiteMS)
                    .WithLocalReminders(r => r.WithResolver(system => new DurableEntityReminderResolver(system)))
                    .WithCustomSerializer(CounterSerializer.CreateSerializerDetails)
                    .WithDurableEntity(definition));
            })
            .Build();

        await host.StartAsync(Ct);
        return host;
    }

    private static IDurableEntityRef<CounterCommand, CounterState, CounterEvent> CounterRef(IHost host, string id) =>
        host.Services.GetRequiredService<IDurableEntityRefs<CounterCommand, CounterState, CounterEvent>>()
            .Get(new EntityId(id));

    private long CountRows(string table)
    {
        using var connection = new Microsoft.Data.Sqlite.SqliteConnection($"Data Source={_databasePath}");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT COUNT(*) FROM {table}";
        return (long)command.ExecuteScalar()!;
    }

    private async Task WriteThenRecover(
        EntityDefinition<CounterState, CounterCommand, CounterEvent> definition, long expectedSnapshots)
    {
        using (var writer = await StartHost(definition))
        {
            var counter = CounterRef(writer, "a");
            await counter.Ask(new Increment(1), AskTimeout());
            await counter.Ask(new Increment(2), AskTimeout());
            // With SnapshotEvery = 2 this third event lands after the snapshot, so recovery needs both.
            await counter.Ask(new LockCounter(), AskTimeout());
            await writer.StopAsync(Ct);
        }

        Assert.Equal(3, CountRows("journal"));
        Assert.Equal(expectedSnapshots, CountRows("snapshot"));

        // A new ActorSystem has nothing in memory: recovery reads and deserializes the stored bytes.
        using var reader = await StartHost(definition);
        var snapshot = await CounterRef(reader, "a").GetStateAsync(AskTimeout());

        Assert.Equal(new CounterState(3, true), snapshot.State);
        Assert.Equal(3, snapshot.SequenceNr);
        await reader.StopAsync(Ct);
    }

    [Fact]
    public Task Union_events_round_trip_through_a_real_journal() =>
        WriteThenRecover(Counter.Definition, expectedSnapshots: 0);

    [Fact]
    public Task Snapshots_and_union_events_round_trip_through_a_real_journal() =>
        WriteThenRecover(
            Counter.Definition with { Options = EntityOptions.Default with { SnapshotEvery = 2 } },
            expectedSnapshots: 1);

    [Fact]
    public async Task Standalone_enum_argument_and_context_survive_a_sqlite_restart()
    {
        var definition = Counter.CreateDefinition(effects: effects => effects
            .Effect((EffectContext context, EnumService service, ReadEnum e) => service.Read(e.Mode, context.Token),
                answer: (e, value) => new EnumRead(value + (int)e.Context),
                retry: Retry.UntilAcknowledged(TimeSpan.FromMilliseconds(250), TimeSpan.FromMilliseconds(250)))) with
        {
            Options = EntityOptions.Default with { WorkTimeout = TimeSpan.FromSeconds(3) },
            Decide = (state, command, ctx) => command switch
            {
                IncrementViaService request => ctx.Then(Work.Issue(new ReadEnum(EnumMode.Debit, EnumMode.Credit)))
                    .Reply(request, new Accepted()),
                _ => Counter.Decide(state, command, ctx),
            },
            OnOutcome = (state, outcome, ctx) => outcome is EnumRead answer
                ? ctx.Persist(new Incremented(answer.Value))
                : Counter.OnOutcome(state, outcome, ctx),
        };
        var first = new EnumService(block: true);
        using (var writer = await StartHost(definition, first))
        {
            await CounterRef(writer, "enum").Ask(new IncrementViaService(1, false), AskTimeout());
            Assert.Equal(EnumMode.Debit, await first.Called.Task.WaitAsync(AskTimeout()));
            await writer.StopAsync(Ct);
        }

        var second = new EnumService(block: false);
        using var reader = await StartHost(definition, second);
        var counter = CounterRef(reader, "enum");
        var recovered = await counter.WaitForStateAsync(state => state.Count == 6, AskTimeout());
        Assert.Equal(EnumMode.Debit, await second.Called.Task.WaitAsync(AskTimeout()));
        Assert.Equal(6, recovered.State.Count);
        Assert.Empty(await counter.GetPendingWorkAsync(AskTimeout()));
        await reader.StopAsync(Ct);
    }

    public enum EnumMode : sbyte { Debit = -4, Credit = 10 }

    public sealed class EnumService(bool block)
    {
        private readonly TaskCompletionSource _answer = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<EnumMode> Called { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task<int> Read(EnumMode mode, CancellationToken cancellation)
        {
            Called.TrySetResult(mode);
            if (block) await _answer.Task.WaitAsync(cancellation);
            return (int)mode;
        }
    }

    public void Dispose()
    {
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
        if (File.Exists(_databasePath)) File.Delete(_databasePath);
    }
}
