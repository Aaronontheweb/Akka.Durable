using Akka.Durable.Tests.Fixtures.Checkouts;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public abstract class CheckoutWorkflowSpecs(ITestOutputHelper output) : CheckoutWorkflowKit(output)
{
    [Fact]
    public async Task Reservation_and_charge_run_in_order_and_finish_the_checkout()
    {
        var run = CheckoutRef("checkout");
        Assert.IsType<Started>((await run.Start(new PlaceOrder("checkout", 100), AskCancellation())).Value);
        Assert.Equal(new OrderPlaced("charge"), (await run.WaitForOutcome(AskCancellation())).Value);
        Assert.Equal(["reserve", "charge"], Services.Issued.Select(item => item.Operation));
    }

    [Fact]
    public async Task An_unstarted_checkout_reports_its_status()
    {
        var status = await CheckoutRef("absent").GetStatusAsync(AskCancellation());
        Assert.Equal(WorkflowRunState.NotStarted, status.State);
        Assert.Empty(status.History);
        Assert.Empty(Services.Issued);
    }

    [Fact]
    public async Task Repeated_starts_attach_to_the_same_run()
    {
        var gate = Gate();
        Services.ReserveAnswer = ct => gate.Task.WaitAsync(ct);
        var run = CheckoutRef("once");
        Assert.IsType<Started>((await run.Start(new PlaceOrder("once", 100), AskCancellation())).Value);
        Assert.IsType<AlreadyRunning>((await run.Start(new PlaceOrder("once", 100), AskCancellation())).Value);
        gate.SetResult(new Reserved("r"));
        await run.WaitForOutcome(AskCancellation());
        Assert.IsType<AlreadyFinished<CheckoutOutcome>>((await run.Start(new PlaceOrder("once", 100), AskCancellation())).Value);
        Assert.Equal(["reserve", "charge"], Services.Issued.Select(item => item.Operation));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_decline_undoes_the_reservation_and_can_retry_an_explicit_business_refusal(bool refuseFirstUndo)
    {
        Services.ChargeAnswer = _ => Task.FromResult<CheckoutFact>(new Declined("no funds"));
        Services.UndoAnswer = _ => Task.FromResult<CheckoutFact>(refuseFirstUndo && Services.Issued.Count(x => x.Operation == "undo") == 1
            ? new UndoRefused() : new Undone());
        var run = CheckoutRef("declined");
        await run.Start(new PlaceOrder("declined", 100), AskCancellation());
        Assert.Equal(new OrderFailed("no funds"), (await run.WaitForOutcome(AskCancellation())).Value);
        Assert.Equal(refuseFirstUndo ? 2 : 1, Services.Issued.Count(item => item.Operation == "undo"));
        if (refuseFirstUndo)
            Assert.Equal(2, Services.Issued.Where(item => item.Operation == "undo").Select(item => item.Delivery.Id).Distinct().Count());
    }

    [Fact]
    public async Task A_bounded_failure_opens_one_ticket_and_waits_for_an_operator()
    {
        Services.ChargeAnswer = _ => Task.FromException<CheckoutFact>(new InvalidOperationException("offline"));
        var run = CheckoutRef("operator");
        await run.Start(new PlaceOrder("operator", 100), AskCancellation());
        var waiting = await run.WaitForStatusAsync(s => s.Operation?.Kind == "Wait", AskCancellation());
        Assert.Contains(waiting.State.History, step => step.AnswerKind == WorkflowAnswerKind.GaveUp);
        Assert.Single(Services.Issued, x => x.Operation == "charge");
        Assert.Single(Services.Issued, x => x.Operation == "ticket");
        await run.Signal(new OperatorSaidAbandon(), "abandon", AskCancellation());
        Assert.Equal(new OrderFailed("charge failed"), (await run.WaitForOutcome(AskCancellation())).Value);
    }

    [Fact]
    public async Task Out_of_stock_finishes_without_charging_or_undoing()
    {
        Services.ReserveAnswer = _ => Task.FromResult<CheckoutFact>(new OutOfStock());
        var run = CheckoutRef("out-of-stock");
        await run.Start(new PlaceOrder("out-of-stock", 100), AskCancellation());
        Assert.Equal(new OrderFailed("out of stock"), (await run.WaitForOutcome(AskCancellation())).Value);
        Assert.Equal("reserve", Assert.Single(Services.Issued).Operation);
    }

    [Fact]
    public async Task An_operator_can_retry_a_failed_charge_without_reserving_again()
    {
        Services.ChargeAnswer = _ => Services.Issued.Count(item => item.Operation == "charge") == 1
            ? Task.FromException<CheckoutFact>(new InvalidOperationException("offline"))
            : Task.FromResult<CheckoutFact>(new Charged("retried"));
        var run = CheckoutRef("retry-charge");
        await run.Start(new PlaceOrder("retry-charge", 100), AskCancellation());
        await run.WaitForStatusAsync(s => s.Operation?.Kind == "Wait", AskCancellation());
        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new OperatorSaidRetry(), "operator", AskCancellation()));
        Assert.Equal(new OrderPlaced("retried"), (await run.WaitForOutcome(AskCancellation())).Value);
        Assert.Equal(["reserve", "charge", "ticket", "charge"], Services.Issued.Select(item => item.Operation));
    }

    [Fact]
    public async Task A_cancellation_queued_during_a_call_is_consumed_at_the_next_wait()
    {
        var charge = Gate();
        Services.ChargeAnswer = ct => charge.Task.WaitAsync(ct);
        var run = CheckoutRef("cancel");
        await run.Start(new PlaceOrder("cancel", 100), AskCancellation());
        await run.WaitForStatusAsync(s => s.Step == 2 && s.PendingCall?.Kind == "Call", AskCancellation());
        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new CancelRequested("duplicate", "billing"), "cancel", AskCancellation()));
        Assert.Empty((await run.GetStatusAsync(AskCancellation())).ConsumedSignals);
        charge.SetResult(new Charged("charge"));
        Assert.Equal(new OrderCancelled("duplicate"), (await run.WaitForOutcome(AskCancellation())).Value);
        var history = (await run.GetStatusAsync(AskCancellation())).History;
        Assert.Equal(new CancelRequested("duplicate", "billing"), Assert.IsType<CheckoutSignal>(history.Single(x => x.SignalId == "cancel").ReadAnswer()).Value);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Restart_reuses_committed_answers_and_redelivers_only_unanswered_work(bool finishBeforeRestart)
    {
        Services.ChargePolicy = Retry.Every(TimeSpan.FromSeconds(1), 2);
        var charge = Gate();
        Services.ChargeAnswer = ct => charge.Task.WaitAsync(ct);
        var run = CheckoutRef("recover");
        await run.Start(new PlaceOrder("recover", 100), AskCancellation());
        await AwaitAssertAsync(() => Assert.Contains(Services.Issued, item => item.Operation == "charge"), cancellationToken: TestCancellation);
        if (finishBeforeRestart)
        {
            charge.SetResult(new Charged("charge"));
            await run.WaitForOutcome(AskCancellation());
        }
        await StopWorkflow("recover");
        charge.TrySetResult(new Charged("charge"));
        Assert.Equal(new OrderPlaced("charge"), (await run.WaitForOutcome(AskCancellation())).Value);
        Assert.Single(Services.Issued, x => x.Operation == "reserve");
        var attempts = Services.Issued.Where(x => x.Operation == "charge").ToArray();
        Assert.Equal(finishBeforeRestart ? 1 : 2, attempts.Length);
        Assert.Single(attempts.Select(x => x.Delivery.Id).Distinct());
    }
}

public sealed class LocalCheckoutWorkflowSpecs(ITestOutputHelper output) : CheckoutWorkflowSpecs(output);
public sealed class ShardedCheckoutWorkflowSpecs(ITestOutputHelper output) : CheckoutWorkflowSpecs(output)
{
    protected override bool Sharded => true;
}
