using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Xunit;

namespace Akka.Durable.Tests;

/// <summary>
/// The two tracks of a request are two outcome commands. Both halves are pure: the request's decision issues
/// an effect, and the outcome's decision persists or rejects. No handler runs here.
/// </summary>
public sealed class RailwayDeciderSpecs
{
    [Fact]
    public void Request_issues_the_calculation_as_data()
    {
        var command = new Adjust(3);

        DeciderScenario.For(Railway.Definition)
            .When(command)
            .ThenNothingPersisted()
            .Issue(new Calculate(command, command.By));
    }

    [Fact]
    public void Success_outcome_persists_and_replies_with_the_new_count()
    {
        var command = new Adjust(3);

        DeciderScenario.For(Railway.Definition)
            .WhenAnswered(Railway.Calculate(command), (Calculation)new Calculated(6))
            .ThenPersisted(new Added(6))
            .ThenReplied(command, new Adjusted(6))
            .ThenState(state => Assert.Equal(6, state.Count));
    }

    [Fact]
    public void Business_rejection_persists_nothing()
    {
        var command = new Adjust(3);

        DeciderScenario.For(Railway.Definition)
            .WhenAnswered(Railway.Calculate(command), (Calculation)new Calculated(-1))
            .ThenNothingPersisted()
            .ThenReplied(command, new AdjustmentRejected("negative result"));
    }

    [Fact]
    public void Failure_outcome_replies_with_the_reason_and_persists_nothing()
    {
        var command = new Adjust(3);

        DeciderScenario.For(Railway.Definition)
            .WhenAnswered(Railway.Calculate(command), (Calculation)new CalculationFailed("failed"))
            .ThenNothingPersisted()
            .ThenReplied(command, new AdjustmentRejected("failed"));
    }

    [Fact]
    public void Events_persisted_with_the_request_are_visible_when_the_outcome_is_decided()
    {
        DeciderScenario.For(Railway.Definition)
            .When(new BeginAdjust(10, 3))
            .ThenPersisted(new Added(10))
            .Issue(new Calculate(new Adjust(3), 3));

        DeciderScenario.For(Railway.Definition)
            .Given(new Added(10))
            .WhenAnswered(Railway.Calculate(new Adjust(3)), (Calculation)new Calculated(3))
            .ThenPersisted(new Added(3))
            .ThenReplied(new Adjust(3), new Adjusted(13))
            .ThenState(state => Assert.Equal(13, state.Count));
    }

    [Fact]
    public void Outcome_decisions_see_the_decision_time_not_the_request_time()
    {
        var finished = DateTimeOffset.UnixEpoch.AddHours(1);
        var command = new Adjust(3);
        var definition = Railway.Definition with
        {
            OnOutcome = (state, outcome, ctx) => outcome is CalculationAnswered answer
                ? OnClockRead(state, Railway.ToCalculation(answer), answer.Request, ctx)
                : Railway.OnOutcome(state, outcome, ctx),
        };
        var issued = DeciderScenario.For(definition).At(DateTimeOffset.UnixEpoch);
        var pending = Railway.Calculate(command);

        issued.At(finished)
            .WhenAnswered(pending, (Calculation)new Calculated(3))
            .ThenReplied(command, new AdjustmentRejected(finished.ToString("O")));
    }

    private static Decision<RailwayCommand, RailwayEvent> OnClockRead(
        RailwayState state, Calculation result, Adjust request,
        DecisionContext<RailwayState, RailwayCommand, RailwayEvent> ctx) =>
        ctx.None().Reply(request, new AdjustmentRejected(ctx.UtcNow.ToString("O")));
}
