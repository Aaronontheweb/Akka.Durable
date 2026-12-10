using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Fixtures.Campaigns;
using Xunit;

namespace Akka.Durable.Tests;

/// <summary>Pure decision tests for the calls an entity makes to a workflow. No ActorSystem.</summary>
public class EntityWorkflowCallDeciderSpecs
{
    private static readonly DateTimeOffset Due = new(2100, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly WorkflowId Campaign1 = new("campaign-test-entity");

    private static DeciderScenario<BillingState, BillingCommand, BillingEvent> Scenario(
        EntityDefinition<BillingState, BillingCommand, BillingEvent>? definition = null) =>
        DeciderScenario.For(definition ?? Billing.Definition);

    private static BillingCommand Command(string name) => name switch
    {
        "start" => new IssueBill(Due),
        "notify" => new PayBill(),
        _ => new StopCampaign("written off"),
    };

    [Theory]
    [InlineData("start")]
    public void A_start_is_asserted_by_value(string command)
    {
        Scenario().When(Command(command))
            .ThenPersisted(new BillIssued())
            .Start(CampaignDelivery.Definition, Campaign1,
                new Invoice("test-entity", Due, TimeSpan.FromDays(7), TimeSpan.FromDays(14), 3));
    }

    [Theory]
    [InlineData("campaign-other", "test-entity", 3, 2100)]
    [InlineData("campaign-test-entity", "other", 3, 2100)]
    [InlineData("campaign-test-entity", "test-entity", 4, 2100)]
    [InlineData("campaign-test-entity", "test-entity", 3, 2101)]
    public void Start_fails_when_the_id_or_the_input_differs(string id, string invoice, int reminders, int year)
    {
        var outcome = Scenario().When(Command("start"));

        Assert.Throws<DurableTestException>(() => outcome.Start(CampaignDelivery.Definition, new WorkflowId(id),
            new Invoice(invoice, new DateTimeOffset(year, 1, 1, 0, 0, 0, TimeSpan.Zero), TimeSpan.FromDays(7), TimeSpan.FromDays(14), reminders)));
    }

    [Fact]
    public void Start_fails_for_a_workflow_type_of_another_name()
    {
        var other = CampaignDelivery.BehindTransport;

        Assert.Throws<DurableTestException>(() => Scenario().When(Command("start")).Start(other, Campaign1,
            new Invoice("test-entity", Due, TimeSpan.FromDays(7), TimeSpan.FromDays(14), 3)));
    }

    [Fact]
    public void A_notify_is_asserted_by_value()
    {
        Scenario().Given(new BillIssued()).When(Command("notify")).Signal(CampaignDelivery.Definition.Of(Campaign1), new Paid());
    }

    [Theory]
    [InlineData("campaign-other", false)]
    [InlineData("campaign-test-entity", true)]
    public void Signal_fails_when_the_id_or_the_fact_differs(string id, bool otherFact)
    {
        var outcome = Scenario().Given(new BillIssued()).When(Command("notify"));
        CampaignFact fact = otherFact ? new StopRequested("x", "y") : new Paid();

        Assert.Throws<DurableTestException>(() => outcome.Signal(CampaignDelivery.Definition.Of(new WorkflowId(id)), fact));
    }

    [Fact]
    public void A_cancel_is_asserted_by_value()
    {
        Scenario().Given(new BillIssued()).When(new StopCampaign("written off"))
            .Signal(CampaignDelivery.Definition.Of(Campaign1), new StopRequested("written off", "billing"));
    }

    [Theory]
    [InlineData("campaign-other", "written off", "billing")]
    [InlineData("campaign-test-entity", "other reason", "billing")]
    [InlineData("campaign-test-entity", "written off", "someone")]
    public void ThenCancelled_fails_when_the_id_the_reason_or_the_caller_differs(string id, string reason, string by)
    {
        var outcome = Scenario().Given(new BillIssued()).When(new StopCampaign("written off"));

        Assert.Throws<DurableTestException>(() => outcome.Signal(CampaignDelivery.Definition.Of(new WorkflowId(id)), new StopRequested(reason, by)));
    }

    [Fact]
    public void An_assertion_for_one_kind_of_call_does_not_match_another_kind()
    {
        var started = Scenario().When(Command("start"));

        Assert.Throws<DurableTestException>(() => started.Signal(CampaignDelivery.Definition.Of(Campaign1), new Paid()));
        Assert.Throws<DurableTestException>(() => started.Signal(CampaignDelivery.Definition.Of(Campaign1), new StopRequested("x", "billing")));
    }

    [Fact]
    public void A_decision_without_work_has_an_empty_work_list() =>
        Assert.Empty(Scenario().When(new CampaignAnswered("Started")).ThenPersisted(new BillingTold("Started")).Work);
}
