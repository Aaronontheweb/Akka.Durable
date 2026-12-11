// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Fixtures.Campaigns;
using Akka.Hosting;
using Akka.Reminders;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

/// <summary>The host checks at startup that the workflows an entity uses are hosted, whatever the order.</summary>
public class EntityUsesWorkflowStartupSpecs
{
    private static IHost Build(
        bool workflowFirst, WorkflowType<Invoice, CampaignFact, CampaignOutcome> hosted, bool reminders = true) =>
        new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddDurableEntities();
                services.AddAkka("uses-startup", builder =>
                {
                    builder.WithCustomSerializer(CampaignSerializer.CreateSerializerDetails)
                        .WithCustomSerializer(BillingSerializer.CreateSerializerDetails);
                    if (reminders) builder.WithLocalReminders(r => r.WithResolver(system => new DurableEntityReminderResolver(system)));
                    if (workflowFirst) builder.WithDurableWorkflow(hosted).WithDurableEntity(Billing.Definition);
                    else builder.WithDurableEntity(Billing.Definition).WithDurableWorkflow(hosted);
                });
            })
            .Build();

    [Fact]
    public async Task A_workflow_registered_before_the_entity_that_uses_it_starts()
    {
        using var host = Build(workflowFirst: true, CampaignDelivery.Definition);

        await host.StartAsync(TestContext.Current.CancellationToken);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task An_entity_that_uses_a_workflow_fails_its_first_start_without_Akka_Reminders()
    {
        using var host = Build(workflowFirst: false, CampaignDelivery.Definition, reminders: false);

        var ct = TestContext.Current.CancellationToken;
        await host.StartAsync(ct);
        var bill = host.Services.GetRequiredService<IDurableEntityRefs<BillingCommand, BillingState, BillingEvent>>().Get(new EntityId("a"));
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => bill.Ask(new IssueBill(DateTimeOffset.UnixEpoch), ct));
        Assert.Contains("Akka.Reminders is not configured", error.Message);
        Assert.False((await bill.GetStateAsync(ct)).State.Issued);
        await host.StopAsync(ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_workflow_of_the_same_protocol_hosted_under_another_name_fails_the_start_before_writing(bool workflowFirst)
    {
        using var host = Build(workflowFirst, CampaignDelivery.BehindTransport);

        var ct = TestContext.Current.CancellationToken;
        await host.StartAsync(ct);
        var bill = host.Services.GetRequiredService<IDurableEntityRefs<BillingCommand, BillingState, BillingEvent>>().Get(new EntityId("a"));
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => bill.Ask(new IssueBill(DateTimeOffset.UnixEpoch), ct));
        Assert.Contains("campaigns", error.Message);
        Assert.Contains("WithDurableWorkflow", error.Message);
        Assert.False((await bill.GetStateAsync(ct)).State.Issued);
        await host.StopAsync(ct);
    }
}
