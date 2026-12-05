using System.Collections.Concurrent;
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class AppliedWorkHostingSpecs(ITestOutputHelper output) : OutboxHostingSpec(output)
{
    private readonly ConcurrentQueue<string> _applied = new();

    protected override ShardedHosting? Sharding => null;

    protected override string EntityPath(string id) =>
        $"/user/{LocalEntityHost.ActorName(Counter.TypeName)}/{Uri.EscapeDataString(id)}";

    protected override RetryPolicy? ProbePolicy =>
        Retry.UntilAcknowledged(TimeSpan.FromMilliseconds(200), TimeSpan.FromMilliseconds(400));

    protected override EntityDefinition<CounterState, CounterCommand, CounterEvent> Definition
    {
        get
        {
            var probe = base.Definition;
            return (probe with
            {
                Decide = (before, command, ctx) => command is Increment increase
                    ? ctx.Persist(new Incremented(2), new Incremented(increase.By - 2))
                        .Execute(new Note("decided"))
                        .Reply(increase, new Accepted())
                    : probe.Decide(before, command, ctx),
            }).OnApplied((before, events, after, ctx) =>
            {
                if (events is not [Incremented first, Incremented second]) return ctx.None();
                var batch = $"{before.Count}:{first.By},{second.By}:{after.Count}";
                _applied.Enqueue(batch);
                return ctx.None().Execute(new Probe(batch));
            });
        }
    }

    [Fact]
    public async Task A_recovered_batch_retries_its_saved_work_without_deriving_it_again()
    {
        const string id = "applied";
        const string batch = "0:2,3:5";
        World.Hold(batch);
        World.OnProbe = (_, _) => Task.FromResult<CounterCommand>(new Noop());

        await CounterRef(id).Ask(new Increment(5), AskCancellation(FirstAskTimeout));
        await AwaitProbeCalls(1);
        Assert.Equal(batch, Assert.Single(_applied));

        await Kill(id);
        World.Release(batch);
        await Eventually(() =>
        {
            Assert.Contains(World.ProbeCalls, call => call.Delivery.Attempt == 2);
            return Task.CompletedTask;
        });
        await AwaitNoReminders(id);

        Assert.Equal([1, 2], Attempts);
        Assert.Single(World.ProbeCalls.Select(call => call.Delivery.Id).Distinct());
        Assert.All(World.ProbeCalls, call => Assert.Equal(batch, call.Effect.Name));
        Assert.Equal("decided", Assert.Single(World.NoteCalls).Effect.Name);
        Assert.Equal(5, (await StateOf(id)).Count);
        Assert.Single(_applied);
    }

    [Fact]
    public void The_scenario_preserves_the_decisions_work_and_places_derived_work_before_the_reply()
    {
        var command = new Increment(5);
        var outcome = DeciderScenario.For(Definition).Given(new Incremented(7)).When(command)
            .ThenPersisted(new Incremented(2), new Incremented(3))
            .ThenEffects(typeof(ExecuteEffect), typeof(ExecuteEffect), typeof(ReplyEffect))
            .ThenReplied(command, new Accepted());
        Assert.Equal(new Note("decided"), Assert.IsType<ExecuteEffect>(outcome.Effects[0].Value).Effect);
        Assert.Equal(new Probe("7:2,3:12"),
            Assert.IsType<ExecuteEffect>(outcome.Effects[1].Value).Effect);
        Assert.Single(_applied);
    }

    [Fact]
    public void Eventless_decisions_keep_their_work_and_a_second_batch_callback_is_refused()
    {
        DeciderScenario.For(Definition).When(new NoHandler("note:explicit"))
            .ThenNothingPersisted()
            .ThenExecuted(new Note("explicit"));
        Assert.Empty(_applied);
        var error = Assert.Throws<InvalidOperationException>(() => Definition.OnApplied((_, _, _, ctx) => ctx.None()));
        Assert.Contains("already declares OnApplied", error.Message);
    }

    [Fact]
    public void Pure_drivers_can_obtain_the_complete_decision_without_a_scenario()
    {
        var definition = Definition;
        var id = new EntityId("pure-driver");
        var state = definition.InitialState(id);
        var ctx = new DecisionContext<CounterState, CounterCommand, CounterEvent>(id, definition.TypeName, DateTimeOffset.UnixEpoch);

        Assert.IsType<Handled<CounterCommand, CounterEvent>>(definition.Decide(state, new Increment(5), ctx).Value);
        Assert.Empty(_applied);
        var complete = Assert.IsType<Handled<CounterCommand, CounterEvent>>(
            definition.DecideForWrite(state, new Increment(5), ctx).Value);

        Assert.Contains(complete.Effects, effect => effect is ExecuteEffect { Effect: Probe { Name: "0:2,3:5" } });
        Assert.Single(_applied);
        Assert.Empty(World.ProbeCalls);
    }
}
