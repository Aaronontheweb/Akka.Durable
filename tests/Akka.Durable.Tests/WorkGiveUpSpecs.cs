using Akka.Actor;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Akka.Hosting.TestKit;
using Akka.Persistence.TestKit;
using Akka.Reminders;
using Akka.Serialization.V2;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using CounterContext = Akka.Durable.DecisionContext<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;
using CounterDecision = Akka.Durable.Decision<Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;

namespace Akka.Durable.Tests;

[AkkaSerializable(Manifest = "counter-fails-before-v1")]
public sealed record FailBefore(
    [property: AkkaField(0)] bool Guard,
    [property: AkkaField(1)] DateTimeOffset Deadline) : ICounterProtocol;

public sealed class WorkGiveUpSpecs(ITestOutputHelper output) : PersistenceTestKit(output: output)
{
    private readonly SpawnedEntityResolver _resolver = new();

    protected override void ConfigureServices(HostBuilderContext context, IServiceCollection services) =>
        services.AddSingleton<Calculator>();

    protected override void ConfigureAkka(AkkaConfigurationBuilder builder, IServiceProvider provider)
    {
        base.ConfigureAkka(builder, provider);
        builder.WithCustomSerializer(CounterSerializer.CreateSerializerDetails)
            .WithLocalReminders(reminders => reminders.WithResolver(_ => _resolver));
    }

    [Theory]
    [InlineData(-1, true, WorkGiveUpReason.DeadlineExpired, 0, "The work deadline expired.")]
    [InlineData(0, false, WorkGiveUpReason.GuardRejected, 0, "The work guard rejected the attempt.")]
    [InlineData(0, true, WorkGiveUpReason.RetriesExhausted, 1, "Delivery failed.")]
    [InlineData(1, true, WorkGiveUpReason.RetriesExhausted, 1, "Delivery failed.")]
    public async Task The_deadline_includes_the_last_tick_and_give_up_reports_why(
        int deadlineTicks, bool guard, WorkGiveUpReason reason, int deliveries, string error)
    {
        var clock = new FrozenClock(Sys.Scheduler);
        var definition = Counter.CreateDefinition(effects: effects => effects
            .Effect((EffectContext context, Calculator service, FailBefore _) => (Task)service.Fail(),
                gaveUp: (_, failure) => new EffectGaveUpNoted($"{failure.Reason}:{failure.Error}"), retry: Retry.Once,
                guard: (_, e) => e.Guard, notAfter: e => e.Deadline)) with
        {
            Decide = (state, command, ctx) => command.Value is IncrementViaService request
                ? ctx.Then(Work.Issue(new FailBefore(guard, ctx.UtcNow.AddTicks(deadlineTicks)))).Reply(request, new Accepted())
                : Counter.Decide(state, command, ctx),
        };
        var services = Host.Services;
        const string id = "deadline";
        var actor = _resolver.Spawn(Sys, id, Props.Create(() =>
            new EntityActor<CounterState, CounterCommand, CounterEvent>(new EntityId(id), definition, services, clock)));
        var ct = TestContext.Current.CancellationToken;
        await actor.Ask<Accepted>((CounterCommand)new IncrementViaService(1, false), ct);

        await AwaitAssertAsync(async () =>
        {
            var state = Assert.IsType<CounterState>((await actor.Ask<EntityStateReply>(GetEntityState.Instance, ct)).State);
            Assert.Equal($"{reason}:{error}", state.LastGaveUp);
        }, cancellationToken: ct);
        Assert.Equal(deliveries, services.GetRequiredService<Calculator>().Deliveries);
    }

    [Fact]
    public async Task Work_that_waits_behind_failing_work_gives_up_at_its_own_deadline()
    {
        // The first item never succeeds and never gives up. The second, for the same receiver, waits behind it and
        // must still give up when its deadline passes.
        var definition = Counter.CreateDefinition(effects: effects => effects
            .Effect((EffectContext context, Calculator service, FailBefore _) => (Task)service.Fail(),
                gaveUp: (_, failure) => new EffectGaveUpNoted($"{failure.Reason}:{failure.Error}"),
                retry: Retry.UntilAcknowledged(TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(200)),
                notAfter: e => e.Deadline)) with
        {
            Decide = (state, command, ctx) => command.Value is IncrementViaService request
                ? ctx.Then(
                        Work.Issue(new FailBefore(true, ctx.UtcNow.AddDays(1))),
                        Work.Issue(new FailBefore(true, ctx.UtcNow.AddSeconds(1))))
                    .Reply(request, new Accepted())
                : Counter.Decide(state, command, ctx),
        };
        var services = Host.Services;
        const string id = "waiting-deadline";
        var actor = _resolver.Spawn(Sys, id, Props.Create(() =>
            new EntityActor<CounterState, CounterCommand, CounterEvent>(new EntityId(id), definition, services, Sys.Scheduler)));
        var ct = TestContext.Current.CancellationToken;
        await actor.Ask<Accepted>((CounterCommand)new IncrementViaService(1, false), ct);

        await AwaitAssertAsync(async () =>
        {
            var state = Assert.IsType<CounterState>((await actor.Ask<EntityStateReply>(GetEntityState.Instance, ct)).State);
            Assert.Equal($"{WorkGiveUpReason.DeadlineExpired}:The work deadline expired.", state.LastGaveUp);
        }, TimeSpan.FromSeconds(15), cancellationToken: ct);
        var pending = await actor.Ask<PendingWorkReply>(GetPendingWork.Instance, ct);
        Assert.Equal(1, Assert.Single(pending.Groups).Count); // the first item still retries
    }

    private sealed class FrozenClock(ITimeProvider scheduler) : ITimeProvider
    {
        public DateTimeOffset Now { get; } = scheduler.Now;
        public TimeSpan MonotonicClock => scheduler.MonotonicClock;
        public TimeSpan HighResMonotonicClock => scheduler.HighResMonotonicClock;
    }

    private sealed class Calculator
    {
        private int _deliveries;
        public int Deliveries => Volatile.Read(ref _deliveries);

        public Task<int> Fail()
        {
            Interlocked.Increment(ref _deliveries);
            return Task.FromException<int>(new InvalidOperationException("Delivery failed."));
        }
    }
}
