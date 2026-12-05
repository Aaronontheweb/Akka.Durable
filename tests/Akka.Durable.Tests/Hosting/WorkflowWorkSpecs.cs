using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Fixtures.Campaigns;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using BillingContext = Akka.Durable.DecisionContext<Akka.Durable.Tests.Fixtures.BillingState, Akka.Durable.Tests.Fixtures.BillingCommand, Akka.Durable.Tests.Fixtures.BillingEvent>;

namespace Akka.Durable.Tests.Hosting;

public sealed class WorkflowWorkSpecs(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    private static readonly EntityDefinition<BillingState, BillingCommand, BillingEvent> Definition =
        new(Billing.TypeName, _ => new BillingState(false, []), Decide, Billing.Evolve);

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services) =>
        services.AddCampaignHandlers();

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        builder.WithCustomSerializer(BillingSerializer.CreateSerializerDetails)
            .WithCustomSerializer(CampaignSerializer.CreateSerializerDetails)
            .WithDurableEntity(Definition)
            .WithDurableWorkflow(Campaign.Definition);

    [Fact]
    public async Task Entity_work_starts_the_workflow_and_signals_a_payment()
    {
        var id = new EntityId("typed-bill");
        var campaignId = Billing.CampaignOf(id);
        var invoice = DurableEntityRef<BillingCommand, BillingState, BillingEvent>(id.Value);
        var campaign = WorkflowRef<Invoice, CampaignState, CampaignFact, CampaignOutcome>(campaignId.Value);

        await invoice.Ask(new IssueBill(new DateTimeOffset(2100, 1, 1, 0, 0, 0, TimeSpan.Zero)), AskCancellation());
        await campaign.WaitForStateAsync(state => state is WorkflowRunning<CampaignState>, AskCancellation());
        await invoice.Ask(new PayBill(), AskCancellation());
        await campaign.WaitForStateAsync(state => state is WorkflowFinished<CampaignOutcome>, AskCancellation());
        await AwaitAssertAsync(async () => Assert.Empty(await invoice.GetPendingWorkAsync(AskCancellation())),
            cancellationToken: TestCancellation);
    }

    private static Decision<BillingCommand, BillingEvent> Decide(BillingState state, BillingCommand command, BillingContext ctx) =>
        command switch
        {
            IssueBill request => ctx.Persist(new BillIssued())
                .Then(Campaign.Definition.Start(Billing.CampaignOf(ctx.EntityId), Billing.InputOf(ctx.EntityId, request.DueAt)))
                .Reply(request, new BillingAck()),
            PayBill request => ctx.Persist(new BillPaid())
                .Then(Campaign.Definition.Of(Billing.CampaignOf(ctx.EntityId)).Signal(new Paid()))
                .Reply(request, new BillingAck()),
            StopCampaign or CrashBilling or CampaignAnswered or CampaignUnreachable => ctx.Unhandled(),
        };
}
