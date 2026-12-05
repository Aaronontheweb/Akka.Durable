using System.Collections.Concurrent;
using Akka.Actor;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Akka.Hosting.TestKit;
using Akka.Persistence.TestKit;
using Akka.Reminders;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using CounterContext = Akka.Durable.DecisionContext<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;
using CounterDecision = Akka.Durable.Decision<Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;
using CounterWork = Akka.Durable.Work<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;

namespace Akka.Durable.Tests;

public sealed class WorkGiveUpSpecs(ITestOutputHelper output) : PersistenceTestKit(output: output)
{
    private readonly ConcurrentDictionary<string, IActorRef> _spawned = new();

    protected override void ConfigureServices(HostBuilderContext context, IServiceCollection services) =>
        services.AddSingleton<Calculator>();

    protected override void ConfigureAkka(AkkaConfigurationBuilder builder, IServiceProvider provider)
    {
        base.ConfigureAkka(builder, provider);
        builder.WithCustomSerializer(CounterSerializer.CreateSerializerDetails)
            .WithLocalReminders(reminders => reminders.WithResolver(_ => new SpawnedEntityResolver(_spawned)));
    }

    [Theory]
    [InlineData(-1, true, WorkGiveUpReason.DeadlineExpired, 0)]
    [InlineData(0, false, WorkGiveUpReason.GuardRejected, 0)]
    [InlineData(0, true, WorkGiveUpReason.RetriesExhausted, 1)]
    [InlineData(1, true, WorkGiveUpReason.RetriesExhausted, 1)]
    public async Task The_deadline_includes_the_last_tick_and_give_up_reports_why(
        int deadlineTicks, bool guard, WorkGiveUpReason reason, int deliveries)
    {
        var clock = new FrozenClock(Sys.Scheduler);
        var definition = Counter.Definition with
        {
            Decide = (state, command, ctx) => command.Value is IncrementViaService request
                ? ctx.Then(CounterWork.Call((Calculator service) => service.Fail(),
                    Retry.Once, with: guard, then: Answered, gaveUp: GaveUp,
                    @while: MayTry, notAfter: ctx.UtcNow.AddTicks(deadlineTicks))).Reply(request, new Accepted())
                : Counter.Decide(state, command, ctx),
        };
        var services = Host.Services;
        var actor = _spawned["deadline"] = Sys.ActorOf(Props.Create(() =>
            new EntityActor<CounterState, CounterCommand, CounterEvent>(new EntityId("deadline"), definition, services, clock)));
        var ct = TestContext.Current.CancellationToken;
        await actor.Ask<Accepted>((CounterCommand)new IncrementViaService(1, false), ct);

        await AwaitAssertAsync(async () =>
        {
            var state = (CounterState)(await actor.Ask<EntityStateReply>(GetEntityState.Instance, ct)).State;
            Assert.Equal(reason.ToString(), state.LastGaveUp);
        }, cancellationToken: ct);
        Assert.Equal(deliveries, services.GetRequiredService<Calculator>().Deliveries);
    }

    private static bool MayTry(CounterState state, bool guard) => guard;

    private static CounterDecision Answered(CounterState state, int answer, bool guard, CounterContext ctx) =>
        throw new InvalidOperationException("This work always fails.");

    private static CounterDecision GaveUp(CounterState state, WorkGiveUpReason reason, bool guard, CounterContext ctx) =>
        ctx.Persist(new GaveUpNoted(reason.ToString(), EndsServiceIncrement: false));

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
