using Akka.Durable.Tests.Fixtures.Campaigns;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public abstract class WorkflowFactsFromOutsideSpecs(ITestOutputHelper output) : CampaignWorkflowKit(output)
{
    [Fact]
    public async Task Signals_are_consumed_in_arrival_order_and_keep_their_ids()
    {
        var run = CampaignRef("ordered");
        await run.Start(InvoiceDue("ordered", DateTimeOffset.UtcNow.AddHours(1)), AskCancellation());
        await run.Signal(new SendNow(), "first", AskCancellation());
        await run.Signal(new PaymentClaimed(), "second", AskCancellation());
        await run.Signal(new Paid(), "third", AskCancellation());
        Assert.IsType<PaidInFull>((await run.WaitForOutcome(AskCancellation())).Value);
        Assert.Equal(["first", "second", "third"], (await run.GetStatusAsync(AskCancellation())).ConsumedSignals);
    }

    [Fact]
    public async Task A_consumed_signal_survives_restart_and_its_duplicate_does_not_answer_the_next_wait()
    {
        var run = CampaignRef("signals");
        await run.Start(InvoiceDue("signals", DateTimeOffset.UtcNow.AddHours(1)), AskCancellation());
        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new SendNow(), "send", AskCancellation()));
        await StopWorkflow("signals");
        await run.WaitForStatusAsync(s => s.Step == 2, AskCancellation());
        Assert.Equal(WorkflowSignalStatus.Duplicate, await run.Signal(new SendNow(), "send", AskCancellation()));
        await run.Signal(new StopRequested("write-off", "billing"), "stop", AskCancellation());
        Assert.Equal(new CampaignStopped("write-off"), (await run.WaitForOutcome(AskCancellation())).Value);
        var history = (await run.GetStatusAsync(AskCancellation())).History;
        Assert.Equal(["send", "stop"], history.Select(entry => entry.SignalId));
        Assert.Equal(new StopRequested("write-off", "billing"), Assert.IsType<CampaignFact>(history[1].ReadAnswer()).Value);
    }

    [Fact]
    public async Task An_unstarted_or_closed_run_refuses_new_signals()
    {
        var run = CampaignRef("once");
        Assert.Equal(WorkflowSignalStatus.NotStarted, await run.Signal(new Paid(), "before", AskCancellation()));
        await run.Start(InvoiceDue("once", DateTimeOffset.UtcNow.AddHours(1)), AskCancellation());
        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new Paid(), "paid", AskCancellation()));
        await run.WaitForOutcome(AskCancellation());
        Assert.Equal(WorkflowSignalStatus.Closed, await run.Signal(new StopRequested("late", "billing"), "late", AskCancellation()));
        Assert.Equal(["paid"], (await run.GetStatusAsync(AskCancellation())).ConsumedSignals);
    }
}

public sealed class LocalWorkflowFactsFromOutsideSpecs(ITestOutputHelper output) : WorkflowFactsFromOutsideSpecs(output);
public sealed class ShardedWorkflowFactsFromOutsideSpecs(ITestOutputHelper output) : WorkflowFactsFromOutsideSpecs(output)
{
    protected override bool Sharded => true;
}
