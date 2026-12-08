using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Xunit;

namespace Akka.Durable.Tests;

public sealed class WorkInspectionSpecs
{
    private sealed record Calculate(int Value, int Offset, string? Label);

    [Fact]
    public void A_pure_test_can_inspect_the_effect_and_drive_both_outcomes()
    {
        var definition = (Counter.Definition with
        {
            Decide = (state, command, ctx) => command switch
            {
                Computed { Value: 0 } => ctx.RetryLater(),
                Computed c => ctx.Persist(new Incremented(state.Count + c.Value + c.Request.By)),
                ComputeGaveUp g => ctx.Persist(new GaveUpNoted($"{g.Reason}:{g.Request.By}", false)),
                _ => Counter.Decide(state, command, ctx),
            },
        }).Effect((Calculator service, Calculate e) => service.Add(e.Value, Durable.Token, Durable.Delivery, e.Label),
            answer: (e, result, _) => new Computed(new IncrementViaService(e.Offset, false), result),
            gaveUp: (e, failure) => new ComputeGaveUp(new IncrementViaService(e.Offset, false), failure.Reason.ToString(), failure.Delivery.Attempt),
            retry: Retry.Once);

        var payload = new Calculate(2, 5, null);
        var item = Work.Issue(payload).Describe("Update the counter.");
        var stored = Assert.IsType<StoredEffect>(item.Inspect());
        Assert.Equal(payload, stored.Effect);
        Assert.Equal("Update the counter.", stored.Options.Description);

        var scenario = DeciderScenario.For(definition).Given(new Incremented(4));
        Assert.Throws<ArgumentException>(() => scenario.WhenAnswered(item, "bad result"));
        Assert.Throws<ArgumentException>(() => scenario.WhenAnswered(item));
        Assert.True(scenario.WhenAnswered(item, 0).RetryRequested);
        scenario.WhenAnswered(item, 8).ThenPersisted(new Incremented(17));
        scenario.WhenWorkGaveUp(item, WorkGiveUpReason.GuardRejected).ThenPersisted(new GaveUpNoted("GuardRejected:5", false));
    }

    private sealed class Calculator
    {
        public Task<int> Add(int value, CancellationToken cancellationToken, WorkDelivery delivery, string? label) =>
            throw new InvalidOperationException("Decision inspection must never call this service.");
    }
}
