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
using Akka.Serialization.V2;
using Akka.Remote.Hosting;
using LinqToDB;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Xunit;
using CounterContext = Akka.Durable.DecisionContext<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;
using CounterDecision = Akka.Durable.Decision<Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;

namespace Akka.Durable.Tests.Hosting;

[AkkaSerializable(Manifest = "typed-double-v1")]
public sealed record DoubleRequest(
    [property: AkkaField(0)] IncrementViaService Request,
    [property: AkkaField(1)] DateTimeOffset? Deadline,
    [property: AkkaField(2)] int Offset = 0) : ICounterProtocol;

public sealed record Doubled(DoubleRequest Effect, int Result);

public sealed record DoubleFailed(IncrementViaService Request);

[Collection(nameof(EntityMetricsSpecs))]
public sealed class TypedWorkSpecs : IDisposable
{
    private readonly string _journal = Path.Combine(Path.GetTempPath(), $"durable-work-{Guid.NewGuid():N}.db");
    private static readonly TimeSpan Wait = TimeSpan.FromMilliseconds(100);
    private static readonly BoundedRetry Policy = Retry.Backoff(Wait, Wait, 3);
    private static readonly EntityDefinition<CounterState, CounterCommand, CounterEvent, CounterOutcome> Definition = CreateDefinition();

    private static EntityDefinition<CounterState, CounterCommand, CounterEvent, CounterOutcome> CreateDefinition(
        bool includeUnregisteredGate = false) =>
        Counter.CreateDefinition(effects: effects =>
        {
            var registered = effects
                .Effect((EffectContext context, ICalculator calculator, DoubleRequest e) => calculator.Double(e.Request.By, e.Request, context.Delivery, context.Token),
                    answer: (e, value) => new Doubled(e, value),
                    gaveUp: (e, _) => new DoubleFailed(e.Request), retry: Policy,
                    guard: (state, _) => !state.Locked, notAfter: e => e.Deadline);
            return includeUnregisteredGate
                ? registered.Effect((EffectContext context, Gate gate, Noop _) => gate.WaitAsync(context.Token))
                : registered;
        }) with
        {
            Decide = Decide,
            OnOutcome = OnOutcome,
            Options = EntityOptions.Default with { WorkTimeout = TimeSpan.FromSeconds(2), SnapshotEvery = 0 },
        };

    [Fact]
    public void Finds_the_entity_effect_registration_by_exact_type()
    {
        var expected = Assert.Single(Counter.Definition.RegisteredEffects, effect => effect.EffectType == typeof(Compute));
        var registration = Assert.IsType<RegisteredEffect>(Counter.Definition.FindRegisteredEffect<Compute>());
        Assert.Equal(expected.EffectType, registration.EffectType);
        Assert.Equal(expected.Manifest, registration.Manifest);
        Assert.Equal(expected.Retry, registration.Retry);
        Assert.Null(Counter.Definition.FindRegisteredEffect<Noop>());

        object issued = new Compute(new IncrementViaService(2, false));
        var byRuntimeType = Assert.IsType<RegisteredEffect>(Counter.Definition.FindRegisteredEffect(issued.GetType()));
        Assert.Equal(expected.Manifest, byRuntimeType.Manifest);
        Assert.Null(Counter.Definition.FindRegisteredEffect(typeof(Noop)));
        Assert.Throws<ArgumentNullException>(() => Counter.Definition.FindRegisteredEffect(null!));
    }

    [Fact]
    public void Definitions_expose_effect_manifests_and_the_settings_used_for_delivery()
    {
        var updated = Definition with { Options = EntityOptions.Default };
        var effects = updated.RegisteredEffects.ToDictionary(effect => effect.EffectType);
        var guarded = effects[typeof(DoubleRequest)];
        Assert.Equal("typed-double-v1", guarded.Manifest);
        Assert.Equal(Policy, guarded.Retry);
        Assert.True(guarded.HasGiveUp);
        Assert.True(guarded.HasGuard);
        var cutoff = DateTimeOffset.UnixEpoch;
        var request = new IncrementViaService(4, false);
        Assert.Equal(cutoff, guarded.DeadlineFor(new DoubleRequest(request, cutoff)));
        Assert.Null(guarded.DeadlineFor(new DoubleRequest(request, null)));

        var unbounded = effects[typeof(Announcement)];
        Assert.Null(unbounded.Retry.Attempts);
        Assert.False(unbounded.HasGiveUp);
        Assert.False(unbounded.HasGuard);
        Assert.Null(unbounded.DeadlineFor(new Announcement("ready")));
    }

    [Fact]
    public async Task Answer_goes_through_OnOutcome_and_can_retry_with_the_original_record()
    {
        using var timeout = Timeout();
        var calls = new Calls();
        using var host = await StartHost(calls);
        var entity = CounterRef(host);

        await entity.Ask(new IncrementViaService(4, false), timeout.Token);
        var first = await calls.Next(timeout.Token);
        Assert.Equal(1, first.Delivery.Attempt);
        Assert.Equal(nameof(DoubleRequest), Assert.Single(await entity.GetPendingWorkAsync(timeout.Token)).Operation);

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

    [Theory]
    [InlineData("Decide", nameof(DoubleRequest))]
    [InlineData("OnOutcome", nameof(Unregistered))]
    public async Task Host_start_names_the_registration_for_a_statically_issued_effect(string decision, string effect)
    {
        var definition = decision == "Decide"
            ? Definition with { Effects = Definition.Effects.Remove(typeof(DoubleRequest)) }
            : Definition with { OnOutcome = (_, _, ctx) => ctx.Then(Work.Issue(new Unregistered("follow-up"))) };

        var failure = await StartupProbe.Start(_ => { }, builder => StartupProbe.HostCounter(builder, definition));
        Assert.Contains(StartupProbe.Messages(failure), message =>
            message.Contains("no effect handler for") && message.Contains($"Add effects: e => e.Effect((EffectContext context, YourService service, {effect} effect)"));
    }

    [Fact]
    public async Task Pending_work_recovers_after_renaming_the_service_interface_method_and_entity_class()
    {
        using var timeout = Timeout();
        var first = new Calls();
        Attempt interrupted;
        using (var writer = await StartHost(first))
        {
            await CounterRef(writer).Ask(new IncrementViaService(9, false), timeout.Token);
            interrupted = await first.Next(timeout.Token);
            var system = writer.Services.GetRequiredService<ActorSystem>();
            var actor = await system.ActorSelection($"/user/{LocalEntityHost.ActorName(Counter.TypeName)}/work/entity")
                .ResolveOne(TimeSpan.FromSeconds(5), timeout.Token);
            // Stop the actor while the service is still waiting. Only the pending work can survive.
            Assert.True(await actor.GracefulStop(TimeSpan.FromSeconds(5), PoisonPill.Instance));
            Assert.False(interrupted.Answer.Task.IsCompleted);
            await writer.StopAsync(timeout.Token);
        }

        var second = new Calls();
        using var reader = await StartHost(second, renamed: true);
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
    public async Task Sharded_recovery_backs_off_under_commands_and_reminders_and_recovers_when_the_registration_returns()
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
        using (var incompatible = await StartHost(unavailable, missingRegistration: true, sharded: true))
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
        Assert.Contains(nameof(DoubleRequest), error.Message.ToString());
        Assert.Contains("Add effects:", error.Cause!.Message);
    }

    private sealed class RecoveryErrors : ReceiveActor
    {
        public RecoveryErrors(ChannelWriter<(Error, long)> attempts) => Receive<Error>(error =>
        {
            if (error.Cause?.Message.Contains(nameof(DoubleRequest), StringComparison.Ordinal) == true)
                attempts.TryWrite((error, Stopwatch.GetTimestamp()));
        });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Recovery_health_reports_the_missing_effect_registration_until_it_returns(bool sharded)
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

        using (var incompatible = await StartHost(new Calls(), missingRegistration: true, sharded: sharded))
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
            Assert.Contains(nameof(DoubleRequest), Assert.IsType<string>(entity["error"]));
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
                journal.AddReadEventAdapter<RewriteWork>("rewrite-work", [typeof(StoredEffect)]));
            var entity = CounterRef(reader);
            var pending = Assert.Single(await entity.GetPendingWorkAsync(ct));
            Assert.Equal(nameof(DoubleRequest), pending.Operation);
            var attempt = await readerCalls.Next(ct);
            attempt.Answer.SetResult(10);
            var snapshot = await entity.WaitForStateAsync(state => state.Count > 0, ct);
            Assert.Equal(110, snapshot.State.Count);
            await reader.StopAsync(ct);
        }, timeout.Token);
    }

    [Fact]
    public async Task Missing_service_refuses_host_start_before_any_entity_is_activated()
    {
        var failure = await StartupProbe.Start(services => services.AddCounterServices(),
            builder => StartupProbe.HostCounter(builder, Definition));

        Assert.Contains(StartupProbe.Messages(failure), message =>
            message.Contains($"Work '{nameof(DoubleRequest)}' requires service {typeof(ICalculator).FullName}.") &&
            message.Contains("Register it in the host, for example with services.AddScoped<ICalculator, YourImplementation>()"));
    }

    [Fact]
    public async Task Host_start_groups_all_missing_services_and_a_scenario_reports_the_same_group()
    {
        var counter = CreateDefinition(includeUnregisteredGate: true);
        var second = new EntityDefinition<CounterState, Noop, CounterEvent>(
            new("second-counter"), counter.InitialState, (_, _, ctx) => ctx.Ignore(), counter.Evolve,
            effects: effects => effects
                .Effect((EffectContext context, ScopedRecorder recorder, Announcement _) => Task.CompletedTask));

        var registered = new ServiceCollection();
        AddPartialServices(registered);
        using var services = registered.BuildServiceProvider();
        var scenarioFailure = Assert.Throws<InvalidOperationException>(() => DeciderScenario.For(counter, services));
        Assert.Contains($"Work '{nameof(DoubleRequest)}' requires service {typeof(ICalculator).FullName}.", scenarioFailure.Message);
        Assert.Contains($"Work '{nameof(Noop)}' requires service {typeof(Gate).FullName}.", scenarioFailure.Message);
        var startup = await StartupProbe.Start(AddPartialServices,
            builder => StartupProbe.HostCounter(builder, counter).WithDurableEntity(second));
        var message = Assert.Single(StartupProbe.Messages(startup).Where(line =>
            line.StartsWith("Durable entity effect registration failed.", StringComparison.Ordinal)).Distinct());
        Assert.StartsWith(scenarioFailure.Message + Environment.NewLine, message);
        Assert.Contains($"[second-counter]{Environment.NewLine}  Work '{nameof(Announcement)}' requires service {typeof(ScopedRecorder).FullName}.",
            message);

        static void AddPartialServices(IServiceCollection services)
        {
            services.AddCounterServices();
            services.RemoveAll<Gate>();
            services.RemoveAll<ScopedRecorder>();
        }
    }

    private static CounterDecision Decide(CounterState state, CounterCommand command, CounterContext ctx) =>
        command switch
        {
            IncrementViaService request => ctx.Then(Work.Issue(new DoubleRequest(request, request.Wait ? ctx.UtcNow : null)))
                .Reply(request, new Accepted()),
            _ => Counter.Decide(state, command, ctx),
        };

    private static CounterDecision OnOutcome(CounterState state, CounterOutcome outcome, CounterContext ctx) =>
        outcome switch
        {
            Doubled { Result: 0 } => ctx.RetryLater(),
            Doubled answer => DecideAnswer(answer, ctx),
            DoubleFailed failure => DecideGiveUp(failure, ctx),
            _ => Counter.OnOutcome(state, outcome, ctx),
        };

    private static CounterDecision DecideAnswer(Doubled answer, CounterContext ctx)
    {
        Assert.NotNull(ctx.Work);
        var effect = answer.Effect;
        return ctx.Persist(new Incremented((effect.Offset == 0 ? effect.Request.By : effect.Offset) + answer.Result));
    }

    private static CounterDecision DecideGiveUp(DoubleFailed failure, CounterContext ctx)
    {
        Assert.NotNull(ctx.Work);
        return ctx.Persist(new GaveUpNoted($"gave up {failure.Request.By}", EndsServiceIncrement: false));
    }

    private static class RenamedEntity
    {
        public static readonly EntityDefinition<CounterState, CounterCommand, CounterEvent, CounterOutcome> Definition =
            Counter.CreateDefinition(effects: effects => effects
                .Effect((EffectContext context, IRenamedCalculator calculator, DoubleRequest e) => calculator.Calculate(e.Request, context.Delivery, context.Token),
                    answer: (e, value) => new Doubled(e, value),
                    gaveUp: (e, _) => new DoubleFailed(e.Request), retry: Policy,
                    guard: (state, _) => !state.Locked, notAfter: e => e.Deadline)) with
            {
                Decide = Handle,
                OnOutcome = TypedWorkSpecs.Definition.OnOutcome,
                Options = TypedWorkSpecs.Definition.Options,
            };

        private static CounterDecision Handle(CounterState state, CounterCommand command, CounterContext ctx) =>
            command switch
            {
                IncrementViaService => throw new InvalidOperationException("Recovery must use the stored effect record."),
                _ => Counter.Decide(state, command, ctx),
            };
    }

    public sealed class RewriteWork : IReadEventAdapter
    {
        public IEventSequence FromJournal(object evt, string manifest) =>
            evt is StoredEffect { Effect: DoubleRequest request } work
                ? EventSequence.Single(work with { Effect = request with { Offset = 100 } })
                : EventSequence.Single(evt);
    }

    public interface ICalculator
    {
        Task<int> Double(int amount, IncrementViaService request, WorkDelivery delivery, CancellationToken cancellationToken);
    }

    private interface IRenamedCalculator
    {
        Task<int> Calculate(IncrementViaService request, WorkDelivery delivery, CancellationToken cancellationToken);
    }

    private sealed class RenamedCalculator(Calls calls) : IRenamedCalculator
    {
        public Task<int> Calculate(IncrementViaService request, WorkDelivery delivery, CancellationToken cancellationToken) =>
            calls.Run(new Attempt(request, delivery, Guid.NewGuid(), new(TaskCreationOptions.RunContinuationsAsynchronously)),
                cancellationToken);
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

    private async Task<IHost> StartHost(Calls calls, bool missingRegistration = false, string? journal = null,
        Action<AkkaPersistenceJournalBuilder>? adapters = null, bool sharded = false, bool renamed = false)
    {
        var host = new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddDurableEntities().AddCounterServices();
                services.AddDurableEntityRecoveryHealthCheck();
                services.AddSingleton(calls);
                if (renamed)
                    services.AddScoped<IRenamedCalculator, RenamedCalculator>();
                else if (!missingRegistration)
                    services.AddScoped<ICalculator, Calculator>();
                services.AddAkka("typed-work", builder =>
                {
                    var definition = missingRegistration
                        ? RenamedEntity.Definition with { Effects = RenamedEntity.Definition.Effects.Remove(typeof(DoubleRequest)) }
                        : renamed ? RenamedEntity.Definition : Definition;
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
                        .WithDurableEntity(definition, sharded ? new ShardedHosting() : null);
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
