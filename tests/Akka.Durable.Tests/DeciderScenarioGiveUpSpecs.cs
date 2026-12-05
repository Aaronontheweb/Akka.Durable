using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Xunit;
using Xunit.Sdk;

namespace Akka.Durable.Tests;

public sealed class DeciderScenarioGiveUpSpecs
{
    private static readonly IncrementViaService Request = new(3, Wait: false);

    [Fact]
    public void The_give_up_continuation_receives_the_context_of_the_failed_work()
    {
        var scenario = DeciderScenario.For(Counter.Definition);
        var outcome = scenario.When(Request)
            .ThenPersisted(new ServiceIncrementStarted(Request))
            .Call<IComputeService>(service => service.Compute(Request, Durable.Delivery, Durable.Token));

        scenario.Given(new ServiceIncrementStarted(Request))
            .WhenWorkGaveUp(Assert.Single(outcome.Work))
            .ThenPersisted(new GaveUpNoted("compute:gave up", EndsServiceIncrement: true))
            .ThenState(state => Assert.Null(state.Pending));
    }

    [Fact]
    public void A_scenario_names_a_missing_give_up_when_asked_to_drive_work_without_one()
    {
        var scenario = DeciderScenario.For(Counter.Definition);
        var announce = Assert.Single(scenario.When(new Announce("notice")).Work);

        var failure = Assert.Throws<XunitException>(() => scenario.WhenWorkGaveUp(announce));
        Assert.Contains("give-up continuation", failure.Message);
    }

    [Fact]
    public void Commands_that_issue_no_work_need_no_give_up()
    {
        var scenario = DeciderScenario.For(Counter.Definition);
        Assert.Empty(scenario.When(new Increment(2)).ThenPersisted(new Incremented(2)).Work);
        Assert.Empty(scenario.When(new GetCount()).ThenReplied(new GetCount(), new CountIs(0)).Work);
    }
}
