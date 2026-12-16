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
        var definition = Counter.CreateDefinition(effects: effects => effects
            .Effect((EffectContext context, Calculator service, Calculate e) => service.Add(e.Value, context.Token, context.Delivery, e.Label),
                answer: (e, result) => new Computed(new IncrementViaService(e.Offset, false), result),
                gaveUp: (e, failure) => new ComputeGaveUp(new IncrementViaService(e.Offset, false), failure.Reason.ToString(), failure.Delivery.Attempt),
                retry: Retry.Once)) with
        {
            OnOutcome = (state, outcome, ctx) => outcome switch
            {
                Computed { Value: 0 } => ctx.RetryLater(),
                Computed c => ctx.Persist(new Incremented(state.Count + c.Value + c.Request.By)),
                ComputeGaveUp g => ctx.Persist(new GaveUpNoted($"{g.Reason}:{g.Request.By}", false)),
                _ => Counter.OnOutcome(state, outcome, ctx),
            },
        };

        var payload = new Calculate(2, 5, null);
        var item = Work.Issue(payload).Describe("Update the counter.");
        var stored = Assert.IsType<StoredEffect>(item.Inspect());
        Assert.Equal(payload, stored.Effect);
        Assert.Equal("Update the counter.", stored.Options.Description);

        var scenario = DeciderScenario.For(definition, requireExplicitNames: false).Given(new Incremented(4));
        var wrongAnswer = Assert.Throws<ArgumentException>(() => scenario.WhenAnswered(item, "bad result"));
        Assert.Contains($"Effect {typeof(Calculate).FullName} expects an answer of type {typeof(int)}", wrongAnswer.Message);
        Assert.Contains($"Received bad result ({typeof(string)})", wrongAnswer.Message);
        Assert.Throws<ArgumentException>(() => scenario.WhenAnswered(item));
        Assert.True(scenario.WhenAnswered(item, 0).RetryRequested);
        scenario.WhenAnswered(item, 8).ThenPersisted(new Incremented(17));
        scenario.WhenWorkGaveUp(item, WorkGiveUpReason.GuardRejected).ThenPersisted(new GaveUpNoted("GuardRejected:5", false));
    }

    [Fact]
    public void Selecting_work_by_effect_type_picks_the_match_among_other_effects()
    {
        var request = new IncrementViaService(3, true);
        var definition = Counter.Definition with
        {
            Decide = (_, _, ctx) => ctx.Then(Work.Issue(new Announcement("sent")), Counter.Compute(request)),
        };
        var scenario = DeciderScenario.For(definition);
        var issued = scenario.When(request).SingleEffect<Compute>();
        scenario.Given(new ServiceIncrementStarted(request)).WhenAnswered(issued, 6)
            .ThenPersisted(new ServiceIncrementFinished(6));
    }

    [Theory]
    [InlineData("answer")]
    [InlineData("give-up")]
    public void An_unhandled_outcome_fails_the_decision(string arrival)
    {
        var definition = Counter.Definition with { OnOutcome = (_, _, ctx) => ctx.Unhandled() };
        var scenario = DeciderScenario.For(definition);
        var work = Counter.Compute(new IncrementViaService(3, false));

        var error = Assert.Throws<InvalidOperationException>(() => arrival == "answer"
            ? scenario.WhenAnswered(work, 6)
            : scenario.WhenWorkGaveUp(work));

        Assert.Contains("OnOutcome did not handle", error.Message);
        Assert.Contains(arrival == "answer" ? nameof(Computed) : nameof(ComputeGaveUp), error.Message);
    }

    private sealed class Calculator
    {
        public Task<int> Add(int value, CancellationToken cancellationToken, WorkDelivery delivery, string? label) =>
            throw new InvalidOperationException("Decision inspection must never call this service.");
    }
}
