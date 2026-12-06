using Akka.Durable.Tests.Fixtures;
using Xunit;
using CounterContext = Akka.Durable.DecisionContext<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;
using CounterDecision = Akka.Durable.Decision<Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;
using CounterWork = Akka.Durable.Work<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;

namespace Akka.Durable.Tests;

public sealed class WorkInspectionSpecs
{
    [Fact]
    public void A_pure_test_can_inspect_the_payload_and_drive_both_continuations()
    {
        var state = new CounterState(4, false);
        var context = new CounterContext(new EntityId("unit-test"), Counter.TypeName, DateTimeOffset.UnixEpoch);
        CounterDecision decision = context.Then(CounterWork.Call((Calculator service) => service.Add(2, Durable.Token, Durable.Delivery, null),
            Retry.Once, with: 5, then: OnAnswer, gaveUp: OnGiveUp).Describe("Update the counter."));

        var item = Assert.Single(decision.WorkItems());
        var call = Assert.IsType<StoredCall>(item.Inspect());
        Assert.Equal(new object?[] { 2, null }, call.BusinessArguments);
        Assert.Equal(4, call.Arguments.Length);
        Assert.Equal((int)StoredArgumentKind.CancellationToken, call.Arguments[1].Kind);
        Assert.Equal((int)StoredArgumentKind.Delivery, call.Arguments[2].Kind);
        Assert.Equal(5, call.Options.Context);
        Assert.Equal("Update the counter.", call.Options.Description);
        Assert.Equal(1, call.Options.AttemptLimit);

        Assert.Throws<ArgumentException>(() => item.Answer(state, context, "bad result"));
        Assert.Throws<ArgumentException>(() => item.Answer(state, context));
        var retry = Assert.IsType<Handled<CounterCommand, CounterEvent>>(item.Answer(state, context, 0).Value);
        Assert.True(retry.RetryRequested);
        var answered = Assert.IsType<Handled<CounterCommand, CounterEvent>>(item.Answer(state, context, 8).Value);
        Assert.Equal(17, Assert.IsType<Incremented>(Assert.Single(answered.Events).Value).By);
        var gaveUp = Assert.IsType<Handled<CounterCommand, CounterEvent>>(
            item.GiveUp(state, context, WorkGiveUpReason.GuardRejected).Value);
        Assert.Equal("GuardRejected:5", Assert.IsType<GaveUpNoted>(Assert.Single(gaveUp.Events).Value).What);
    }

    private static CounterDecision OnAnswer(CounterState state, int answer, int with, CounterContext ctx) =>
        answer == 0 ? ctx.RetryLater() : ctx.Persist(new Incremented(state.Count + answer + with));

    private static CounterDecision OnGiveUp(CounterState state, WorkGiveUpReason reason, int with, CounterContext ctx) =>
        ctx.Persist(new GaveUpNoted($"{reason}:{with}", EndsServiceIncrement: false));

    private sealed class Calculator
    {
        public Task<int> Add(int value, CancellationToken cancellationToken, WorkDelivery delivery, string? label) =>
            throw new InvalidOperationException("Decision inspection must not call this service.");
    }
}
