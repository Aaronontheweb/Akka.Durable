using System.Diagnostics;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Cluster.Hosting;
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.TestKit;
using Akka.Event;
using Akka.Hosting;
using Akka.Persistence.Journal;
using Akka.Persistence.Hosting;
using Akka.Persistence.Sql.Hosting;
using Akka.Reminders;
using Akka.Remote.Hosting;
using LinqToDB;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Xunit;
using CounterContext = Akka.Durable.DecisionContext<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;
using CounterDecision = Akka.Durable.Decision<Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;
using CounterWork = Akka.Durable.Work<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;

namespace Akka.Durable.Tests.Hosting;

[Collection(nameof(EntityMetricsSpecs))]
public sealed class TypedWorkSpecs : IDisposable
{
    private readonly string _journal = Path.Combine(Path.GetTempPath(), $"durable-work-{Guid.NewGuid():N}.db");
    private static readonly TimeSpan Wait = TimeSpan.FromMilliseconds(100);
    private static readonly BoundedRetry Policy = Retry.Backoff(Wait, Wait, 3);
    private static readonly EntityDefinition<CounterState, CounterCommand, CounterEvent> Definition =
        Counter.Definition with
        {
            Decide = Decide,
            Options = EntityOptions.Default with { WorkTimeout = TimeSpan.FromSeconds(2), SnapshotEvery = 0 },
        };

    [Fact]
    public async Task Result_and_retry_later_reach_the_named_continuation_with_the_original_request()
    {
        using var timeout = Timeout();
        var calls = new Calls();
        using var host = await StartHost(calls);
        var entity = CounterRef(host);

        await entity.Ask(new IncrementViaService(4, false), timeout.Token);
        var first = await calls.Next(timeout.Token);
        Assert.Equal(1, first.Delivery.Attempt);
        Assert.Equal("increment.compute", Assert.Single(await entity.GetPendingWorkAsync(timeout.Token)).Operation);
        Assert.Equal("increment.done", Assert.Single(await entity.GetPendingWorkAsync(timeout.Token)).Then);

        first.Answer.SetResult(0);
        var second = await calls.Next(timeout.Token);
        Assert.Equal(first.Delivery.Id, second.Delivery.Id);
        Assert.Equal(2, second.Delivery.Attempt);
        Assert.NotEqual(first.Scope, second.Scope);
        Assert.Equal(first.Request, second.Request);
        second.Answer.SetResult(8);

        await entity.WaitForStateAsync(state => state.Count == 12, timeout.Token);
        Assert.Empty(await entity.GetPendingWorkAsync(timeout.Token));
    }

    [Fact]
    public async Task Guard_reads_the_current_state_before_retry_and_runs_give_up_once()
    {
        using var timeout = Timeout();
        var calls = new Calls();
        using var host = await StartHost(calls);
        var entity = CounterRef(host);

        await entity.Ask(new IncrementViaService(7, false), timeout.Token);
        var first = await calls.Next(timeout.Token);
        await entity.Ask(new LockCounter(), timeout.Token);
        first.Answer.SetException(new InvalidOperationException("no answer"));

        var after = await entity.WaitForStateAsync(state => state.LastGaveUp is not null, timeout.Token);
        Assert.Equal("gave up 7", after.State.LastGaveUp);
        Assert.False(calls.HasMore);
        Assert.Empty(await entity.GetPendingWorkAsync(timeout.Token));
    }

    [Fact]
    public async Task Expired_work_gives_up_without_entering_the_service()
    {
        using var timeout = Timeout();
        var calls = new Calls();
        using var host = await StartHost(calls);
        var entity = CounterRef(host);
        await entity.Ask(new IncrementViaService(11, true), timeout.Token);

        var state = await entity.WaitForStateAsync(value => value.LastGaveUp is not null, timeout.Token);
        Assert.Equal("gave up 11", state.State.LastGaveUp);
        Assert.False(calls.HasMore);
        Assert.Empty(await entity.GetPendingWorkAsync(timeout.Token));
    }

    [Fact]
    public void Anonymous_continuation_fails_with_the_parameter_to_fix()
    {
        var request = new IncrementViaService(1, false);
        var error = Assert.Throws<ArgumentException>(() => CounterWork.Call(
            (ICalculator calculator) => calculator.Double(request.By, request, Durable.Delivery, Durable.Token),
            Policy, with: request, then: static (_, _, _, ctx) => ctx.Ignore(), gaveUp: OnFailure));
        Assert.Equal("then", error.ParamName);
        Assert.Contains("named static method", error.Message);
    }

    [Fact]
    public async Task Pending_work_recovers_after_a_restart_with_the_same_id_and_serialized_arguments()
    {
        using var timeout = Timeout();
        var first = new Calls();
        Attempt interrupted;
        using (var writer = await StartHost(first))
        {
            await CounterRef(writer).Ask(new IncrementViaService(9, false), timeout.Token);
            interrupted = await first.Next(timeout.Token);
            await writer.StopAsync(timeout.Token);
        }

        var second = new Calls();
        using var reader = await StartHost(second);
        var entity = CounterRef(reader);
        Assert.Single(await entity.GetPendingWorkAsync(timeout.Token));
        var next = await second.Next(timeout.Token);
        Assert.Equal(interrupted.Delivery.Id, next.Delivery.Id);
        Assert.Equal(2, next.Delivery.Attempt);
        Assert.Equal(interrupted.Request, next.Request);
        next.Answer.SetResult(2);
        await entity.WaitForStateAsync(state => state.Count == 11, timeout.Token);
        Assert.Empty(await entity.GetPendingWorkAsync(timeout.Token));
    }

    [Fact]
    public async Task Sharded_recovery_backs_off_under_commands_and_reminders_and_recovers_when_the_method_returns()
    {
        using var timeout = Timeout();
        var ct = timeout.Token;
        var first = new Calls();
        Attempt interrupted;
        ScheduledReminder wake;
        using (var writer = await StartHost(first, sharded: true))
        {
            await CounterRef(writer).Ask(new IncrementViaService(9, false), ct);
            interrupted = await first.Next(ct);
            var client = writer.Services.GetRequiredService<ActorSystem>().ReminderClient()
                .CreateClient(Counter.TypeName.Value, "work");
            wake = Assert.Single((await client.ListRemindersAsync(ct)).Reminders);
            await writer.StopAsync(ct);
        }

        var unavailable = new Calls();
        using (var incompatible = await StartHost(unavailable, registerService: false, sharded: true))
        {
            var system = incompatible.Services.GetRequiredService<ActorSystem>();
            var attempts = Channel.CreateUnbounded<(Error Error, long At)>();
            var listener = system.ActorOf(Props.Create(() => new RecoveryErrors(attempts.Writer)));
            system.EventStream.Subscribe(listener, typeof(Error));
            var entity = CounterRef(incompatible);
            entity.Tell(new Increment(100));
            var firstFailure = await attempts.Reader.ReadAsync(ct);
            AssertRecoveryError(firstFailure.Error);

            var secondFailure = attempts.Reader.ReadAsync(ct).AsTask();
            using var traffic = new PeriodicTimer(TimeSpan.FromMilliseconds(25));
            while (!secondFailure.IsCompleted)
            {
                entity.Tell(new Increment(100));
                wake.Deliver(system);
                await traffic.WaitForNextTickAsync(ct);
            }
            var secondAttempt = await secondFailure;
            AssertRecoveryError(secondAttempt.Error);
            Assert.True(Stopwatch.GetElapsedTime(firstFailure.At, secondAttempt.At) >= TimeSpan.FromMilliseconds(800),
                "The first retry should wait for the one-second backoff.");

            // Two failures give a two-second backoff. Keep delivering through the shard throughout this window.
            var window = Stopwatch.StartNew();
            while (window.Elapsed < TimeSpan.FromMilliseconds(1300))
            {
                entity.Tell(new Increment(100));
                wake.Deliver(system);
                Assert.False(attempts.Reader.TryPeek(out _), "Recovery retried before the backoff elapsed.");
                await traffic.WaitForNextTickAsync(ct);
            }
            Assert.False(attempts.Reader.TryPeek(out _), "Expected only two recovery errors during the observation window.");
            Assert.False(unavailable.HasMore);
            await incompatible.StopAsync(ct);
        }

        var restored = new Calls();
        using var repaired = await StartHost(restored, sharded: true);
        var recovered = CounterRef(repaired);
        Assert.Equal(0, (await recovered.GetStateAsync(ct)).State.Count);
        var next = await restored.Next(ct);
        Assert.Equal(interrupted.Delivery.Id, next.Delivery.Id);
        Assert.Equal(2, next.Delivery.Attempt);
        Assert.Equal(interrupted.Request, next.Request);
        next.Answer.SetResult(2);
        await recovered.WaitForStateAsync(state => state.Count == 11, ct);
        Assert.Empty(await recovered.GetPendingWorkAsync(ct));
        await repaired.StopAsync(ct);
    }

    private static void AssertRecoveryError(Error error)
    {
        Assert.Contains("cannot recover", error.Message.ToString());
        Assert.Contains("increment.compute", error.Message.ToString());
        Assert.Contains("Restore its method", error.Message.ToString());
        Assert.Contains("IReadEventAdapter", error.Message.ToString());
    }

    private sealed class RecoveryErrors : ReceiveActor
    {
        public RecoveryErrors(ChannelWriter<(Error, long)> attempts) => Receive<Error>(error =>
        {
            if (error.Cause?.Message.Contains("increment.compute", StringComparison.Ordinal) == true)
                attempts.TryWrite((error, Stopwatch.GetTimestamp()));
        });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Recovery_health_reports_the_missing_stored_name_until_the_method_returns(bool sharded)
    {
        using var timeout = Timeout();
        var ct = timeout.Token;
        var calls = new Calls();
        ScheduledReminder wake;
        using (var writer = await StartHost(calls, sharded: sharded))
        {
            await CounterRef(writer).Ask(new IncrementViaService(9, false), ct);
            await calls.Next(ct);
            var client = writer.Services.GetRequiredService<ActorSystem>().ReminderClient()
                .CreateClient(Counter.TypeName.Value, "work");
            wake = Assert.Single((await client.ListRemindersAsync(ct)).Reminders);
            await writer.StopAsync(ct);
        }

        using (var incompatible = await StartHost(new Calls(), registerService: false, sharded: sharded))
        {
            Assert.Equal(HealthStatus.Healthy, (await CheckRecoveryHealth(incompatible, ct)).Status);
            wake.Deliver(incompatible.Services.GetRequiredService<ActorSystem>());

            using var poll = new PeriodicTimer(TimeSpan.FromMilliseconds(25));
            var health = await CheckRecoveryHealth(incompatible, ct);
            while (health.Status == HealthStatus.Healthy && await poll.WaitForNextTickAsync(ct))
                health = await CheckRecoveryHealth(incompatible, ct);

            Assert.Equal(HealthStatus.Unhealthy, health.Status);
            var entity = Assert.Single(Assert.IsAssignableFrom<IEnumerable<IReadOnlyDictionary<string, string>>>(health.Data["entities"]));
            Assert.Equal(Counter.TypeName.Value, entity["entityType"]);
            Assert.Equal("work", entity["entityId"]);
            Assert.Contains("Stored durable pin 'increment.compute' is missing", entity["error"]);
            await incompatible.StopAsync(ct);
        }

        var restored = new Calls();
        using var repaired = await StartHost(restored, sharded: sharded);
        wake.Deliver(repaired.Services.GetRequiredService<ActorSystem>());
        var attempt = await restored.Next(ct);
        attempt.Answer.SetResult(2);
        await CounterRef(repaired).WaitForStateAsync(state => state.Count == 11, ct);
        var healthy = await CheckRecoveryHealth(repaired, ct);
        Assert.Equal(HealthStatus.Healthy, healthy.Status);
        Assert.Empty(healthy.Data);
        await repaired.StopAsync(ct);
    }

    private static async Task<HealthReportEntry> CheckRecoveryHealth(IHost host, CancellationToken ct)
    {
        const string name = "akka-durable-entity-recovery";
        var report = await host.Services.GetRequiredService<HealthCheckService>()
            .CheckHealthAsync(check => check.Name == name, ct);
        return report.Entries[name];
    }

    [Fact]
    public async Task Journal_fixture_replays_pending_work_through_a_read_adapter()
    {
        using var timeout = Timeout();
        var writerCalls = new Calls();
        await JournalFixture.CaptureAsync(_journal, async (database, ct) =>
        {
            using var writer = await StartHost(writerCalls, journal: database);
            var entity = CounterRef(writer);
            await entity.Ask(new IncrementViaService(5, false), ct);
            await writerCalls.Next(ct);
            Assert.Single(await entity.GetPendingWorkAsync(ct));
            await writer.StopAsync(ct);
        }, timeout.Token);

        await JournalFixture.RecoverAsync(_journal, async (database, ct) =>
        {
            var readerCalls = new Calls();
            using var reader = await StartHost(readerCalls, journal: database, adapters: journal =>
                journal.AddReadEventAdapter<RewriteWork>("rewrite-work", [typeof(StoredCall)]));
            var entity = CounterRef(reader);
            var pending = Assert.Single(await entity.GetPendingWorkAsync(ct));
            Assert.Equal("increment.updated", pending.Then);
            var attempt = await readerCalls.Next(ct);
            attempt.Answer.SetResult(10);
            var snapshot = await entity.WaitForStateAsync(state => state.Count > 0, ct);
            Assert.Equal(110, snapshot.State.Count);
            await reader.StopAsync(ct);
        }, timeout.Token);
    }

    [Fact]
    public async Task Missing_service_refuses_the_decision_before_the_journal_write_and_reply()
    {
        using var timeout = Timeout();
        using var host = await StartHost(new Calls(), registerService: false);
        var entity = CounterRef(host);
        var before = await entity.GetStateAsync(timeout.Token);
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            entity.Ask(new IncrementViaService(1, false), timeout.Token));
        Assert.Contains(nameof(ICalculator), error.Message);
        Assert.Equal(before, await entity.GetStateAsync(timeout.Token));
        Assert.Empty(await entity.GetPendingWorkAsync(timeout.Token));
    }

    private static CounterDecision Decide(CounterState state, CounterCommand command, CounterContext ctx)
    {
        if (command is not IncrementViaService request)
            return Counter.Decide(state, command, ctx);
        var work = CounterWork.Call((ICalculator calculator) => calculator.Double(request.By, request, Durable.Delivery, Durable.Token),
            Policy, with: request, @while: Unlocked, notAfter: request.Wait ? ctx.UtcNow : null, then: OnDoubled, gaveUp: OnFailure);
        return ctx.None().Then(work).Reply(request, new Accepted());
    }

    private static bool Unlocked(CounterState state, IncrementViaService request) => !state.Locked;

    [Durable("increment.done")]
    private static CounterDecision OnDoubled(CounterState state, int doubled, IncrementViaService request, CounterContext ctx) =>
        doubled == 0 ? ctx.RetryLater() : ctx.Persist(new Incremented(request.By + doubled));

    private static CounterDecision OnFailure(CounterState state, IncrementViaService request, CounterContext ctx) =>
        ctx.Persist(new GaveUpNoted($"gave up {request.By}", EndsServiceIncrement: false));

    private static class UpgradedContinuations
    {
        [Durable("increment.updated")]
        private static CounterDecision OnDoubledAfterUpgrade(CounterState state, int doubled, IncrementViaService request, CounterContext ctx) =>
            ctx.Persist(new Incremented(100 + doubled));
    }

    public sealed class RewriteWork : IReadEventAdapter
    {
        public IEventSequence FromJournal(object evt, string manifest) =>
            evt is StoredCall { Options.Then: { } then } call
                ? EventSequence.Single(call with { Options = call.Options with { Then = then with { Name = "increment.updated" } } })
                : EventSequence.Single(evt);
    }

    public interface ICalculator
    {
        [Durable("increment.compute")]
        Task<int> Double(int amount, IncrementViaService request, WorkDelivery delivery, CancellationToken cancellationToken);
    }

    private sealed class Calculator(Calls calls) : ICalculator
    {
        private readonly Guid _scope = Guid.NewGuid();
        public Task<int> Double(int amount, IncrementViaService request, WorkDelivery delivery, CancellationToken cancellationToken)
        {
            Assert.Equal(request.By, amount);
            return calls.Run(new Attempt(request, delivery, _scope,
                new(TaskCreationOptions.RunContinuationsAsynchronously)), cancellationToken);
        }
    }

    private sealed record Attempt(IncrementViaService Request, WorkDelivery Delivery, Guid Scope, TaskCompletionSource<int> Answer);

    private sealed class Calls
    {
        private readonly Channel<Attempt> _attempts = Channel.CreateUnbounded<Attempt>();
        public bool HasMore => _attempts.Reader.TryPeek(out _);
        public ValueTask<Attempt> Next(CancellationToken cancellationToken) => _attempts.Reader.ReadAsync(cancellationToken);

        public async Task<int> Run(Attempt attempt, CancellationToken cancellationToken)
        {
            await _attempts.Writer.WriteAsync(attempt, cancellationToken);
            return await attempt.Answer.Task.WaitAsync(cancellationToken);
        }
    }

    private async Task<IHost> StartHost(Calls calls, bool registerService = true, string? journal = null,
        Action<AkkaPersistenceJournalBuilder>? adapters = null, bool sharded = false)
    {
        var host = new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddDurableEntities();
                services.AddDurableEntityRecoveryHealthCheck();
                services.AddSingleton(calls);
                if (registerService)
                    services.AddScoped<ICalculator, Calculator>();
                services.AddAkka("typed-work", builder =>
                {
                    if (sharded)
                        builder.WithRemoting("localhost", 0).WithClustering().AddStartup((system, _) =>
                        {
                            var cluster = Akka.Cluster.Cluster.Get(system);
                            cluster.Join(cluster.SelfAddress);
                        });
                    builder.WithSqlPersistence(connectionString: $"Data Source={journal ?? _journal}", providerName: ProviderName.SQLiteMS,
                            journalBuilder: adapters)
                        .WithLocalReminders(r => r.WithResolver(system => new DurableEntityReminderResolver(system)))
                        .WithCustomSerializer(CounterSerializer.CreateSerializerDetails)
                        .WithDurableEntity(Definition, sharded ? new ShardedHosting() : null);
                });
            })
            .Build();
        await host.StartAsync(TestContext.Current.CancellationToken);
        return host;
    }

    private static IDurableEntityRef<CounterCommand, CounterState, CounterEvent> CounterRef(IHost host) =>
        host.Services.GetRequiredService<IDurableEntityRefs<CounterCommand, CounterState, CounterEvent>>().Get(new EntityId("work"));

    private static CancellationTokenSource Timeout()
    {
        var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(20));
        return timeout;
    }

    public void Dispose()
    {
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
        File.Delete(_journal);
    }
}
