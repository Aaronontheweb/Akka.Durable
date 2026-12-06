using Akka.Durable.Tests.Fixtures.Checkouts;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public abstract class WorkflowHeldFactsSpecs(ITestOutputHelper output) : CheckoutWorkflowKit(output)
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_signal_held_during_charge_is_applied_only_when_the_checkout_reaches_its_wait(bool restart)
    {
        Services.ChargePolicy = Retry.Every(TimeSpan.FromSeconds(1), 2);
        var gate = Gate();
        Services.ChargeAnswer = ct => gate.Task.WaitAsync(ct);
        var run = CheckoutRef("held");
        await run.Start(new PlaceOrder("held", 100), AskCancellation());
        await run.WaitForStatusAsync(status => status.Step == 2, AskCancellation());
        Assert.Equal(WorkflowSignalStatus.Accepted,
            await run.Signal(new CancelRequested("customer stopped", "billing"), "stop", AskCancellation()));
        Assert.Empty((await run.GetStatusAsync(AskCancellation())).ConsumedSignals);
        if (restart)
        {
            await StopWorkflow("held");
            await run.WaitForStatusAsync(status => status.Step == 2, AskCancellation());
        }
        gate.SetResult(new Charged("charge"));
        Assert.Equal(new OrderCancelled("customer stopped"), (await run.WaitForOutcome(AskCancellation())).Value);
        Assert.Equal(["stop"], (await run.GetStatusAsync(AskCancellation())).ConsumedSignals);
        Assert.Single(Services.Issued, item => item.Operation == "undo");
    }

    [Fact]
    public async Task A_finished_checkout_never_consumes_a_new_signal()
    {
        var run = CheckoutRef("done");
        await run.Start(new PlaceOrder("done", 100), AskCancellation());
        Assert.Equal(new OrderPlaced("charge"), (await run.WaitForOutcome(AskCancellation())).Value);
        Assert.Equal(WorkflowSignalStatus.Closed,
            await run.Signal(new CancelRequested("too late", "billing"), "late", AskCancellation()));
        Assert.Empty((await run.GetStatusAsync(AskCancellation())).ConsumedSignals);
    }
}

public sealed class LocalWorkflowHeldFactsSpecs(ITestOutputHelper output) : WorkflowHeldFactsSpecs(output);
public sealed class ShardedWorkflowHeldFactsSpecs(ITestOutputHelper output) : WorkflowHeldFactsSpecs(output)
{
    protected override bool Sharded => true;
}
