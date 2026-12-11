// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Fixtures.Campaigns;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

/// <summary>
/// One smoke spec for each call an entity makes to a workflow: the billing entity starts, notifies and cancels its
/// invoice's reminder campaign. Both are hosted locally.
/// </summary>
public sealed class EntityStartsWorkflowSmokeSpecs(ITestOutputHelper output) : EntityCallsKit(output)
{
    [Fact]
    public async Task A_start_reaches_the_workflow()
    {
        await Issue("b1");
        await AwaitCampaign("b1", WorkflowRunState.Running, status => Assert.Equal("WaitUntil", status.Operation?.Kind));
    }

    [Fact]
    public async Task A_start_that_was_not_answered_is_completed_after_the_entity_restarts()
    {
        Calls.Fail("start", upTo: 1, Break.Hang);
        await Issue("b2");
        await AwaitAttempts("start", 1);
        await Crash("b2");
        await AwaitCampaign("b2", WorkflowRunState.Running);
        Assert.True(Calls.Count("start") >= 2);
        Assert.Equal(1, WorkflowStarts);
    }

    [Fact]
    public async Task Cancellation_is_delivered_as_a_workflow_signal()
    {
        await Issue("b3");
        await AwaitCampaign("b3", WorkflowRunState.Running);
        await Bill("b3").Ask(new StopCampaign("written off"), AskCancellation());
        var outcome = await Campaigns("b3").WaitForOutcome(AskCancellation());
        Assert.Equal("written off", Assert.IsType<CampaignStopped>(outcome.Value).Reason);
        await AwaitAssertAsync(async () => Assert.Empty(await Bill("b3").GetPendingWorkAsync(AskCancellation())),
            cancellationToken: TestCancellation);
    }
}

/// <summary>An entity that uses a workflow type which is not hosted cannot start.</summary>
public sealed class EntityUsesUnhostedWorkflowSmokeSpecs
{
    [Fact]
    public async Task The_first_start_names_the_missing_workflow_before_a_positive_reply()
    {
        using var host = new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddDurableEntities();
                services.AddAkka("unhosted-workflow", builder => builder
                    .WithCustomSerializer(CampaignSerializer.CreateSerializerDetails)
                    .WithCustomSerializer(BillingSerializer.CreateSerializerDetails)
                    .WithDurableEntity(Billing.Definition));
            })
            .Build();

        var ct = TestContext.Current.CancellationToken;
        await host.StartAsync(ct);
        var bill = host.Services.GetRequiredService<IDurableEntityRefs<BillingCommand, BillingState, BillingEvent>>()
            .Get(new EntityId("missing-workflow"));
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            bill.Ask(new IssueBill(DateTimeOffset.UtcNow.AddDays(1)), ct));
        Assert.Contains("campaigns", ex.Message);
        Assert.Contains("WithDurableWorkflow", ex.Message);
        Assert.False((await bill.GetStateAsync(ct)).State.Issued);
        Assert.Empty(await bill.GetPendingWorkAsync(ct));
        await host.StopAsync(ct);
    }
}
