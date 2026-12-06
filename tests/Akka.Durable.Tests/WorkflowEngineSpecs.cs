using Akka.Durable.Tests.Fixtures.Checkouts;
using Akka.Durable.Tests.Hosting;
using Xunit;

namespace Akka.Durable.Tests;

public sealed class WorkflowEngineSpecs(ITestOutputHelper output) : CheckoutWorkflowKit(output)
{
    [Fact]
    public async Task A_wrong_signal_protocol_is_refused_before_it_is_written()
    {
        var blocked = Gate();
        Services.ReserveAnswer = ct => blocked.Task.WaitAsync(ct);
        var run = CheckoutRef("protocol");
        await run.Start(new PlaceOrder("protocol", 100), AskCancellation());
        var before = await run.WaitForStatusAsync(s => s.PendingCall is not null, AskCancellation());
        var route = WorkTargetRoute.Get(Sys, workflow: true, Checkout.Definition.Name.Value);
        await Assert.ThrowsAsync<ArgumentException>(() => route.Ask("protocol", new RunSignal("bad", new PlaceOrder("bad", 1)),
            null, AskCancellation()));
        var after = await run.WaitForStatusAsync(s => s.PendingCall is not null, AskCancellation());
        Assert.Equal(before.SequenceNr, after.SequenceNr);
        Assert.Empty(after.State.History);
    }

    [Fact]
    public async Task A_late_attempt_answer_cannot_replace_the_committed_answer()
    {
        Services.ChargePolicy = Retry.Every(TimeSpan.FromSeconds(1), 2);
        var blocked = Gate();
        Services.ChargeAnswer = _ => blocked.Task;
        var run = CheckoutRef("late");
        await run.Start(new PlaceOrder("late", 100), AskCancellation());
        await AwaitAssertAsync(() => Assert.Single(Services.Issued, item => item.Operation == "charge"),
            cancellationToken: TestCancellation);
        await StopWorkflow("late");

        Services.ChargeAnswer = _ => Task.FromResult<CheckoutFact>(new Charged("recovered"));
        Assert.Equal(new OrderPlaced("recovered"), (await run.WaitForOutcome(AskCancellation())).Value);
        blocked.SetResult(new Charged("late"));
        var status = await run.GetStatusAsync(AskCancellation());
        Assert.Equal(new OrderPlaced("recovered"), status.Outcome.Value);
        Assert.Single(status.History, step => step.ReadAnswer() is CheckoutFact { Value: Charged });
    }
}
