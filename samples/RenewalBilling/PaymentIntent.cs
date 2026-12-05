using Akka.Durable;
using Turn = Akka.Durable.Handled<RenewalBilling.IntentCommand, RenewalBilling.IntentEvent>;

namespace RenewalBilling;

public static class PaymentIntent
{
    public static Turn Decide(IntentState state, IntentCommand command) => command switch
    {
        BeginCharge begin => state.Status == IntentStatus.Missing
            ? Turn.Record(new ChargeStarted(begin.Bill)).Execute(new ConfirmCard(begin.Bill)).Reply(begin, new Ack(true))
            : Turn.NoChange.Reply(begin, new Ack(state.Bill == begin.Bill)),

        // A stop can beat the original start. Closing this attempt also fences a redelivered BeginCharge.
        StopCharge stop when state.Status == IntentStatus.Missing => Close(stop.Bill).Reply(stop, new Ack(true)),
        StopCharge stop => state.Bill == stop.Bill && state.Status == IntentStatus.Confirming
            ? Turn.Record(new StopRequested()).Execute(new ReconcileCard(stop.Bill)).Reply(stop, new Ack(true))
            : Turn.NoChange.Reply(stop, new Ack(state.Bill == stop.Bill)),

        ProcessorResult result => Observe(state, result)
    };

    // The processor reply, a webhook, and lookup after a stop all enter through this rule.
    private static Turn Observe(IntentState state, ProcessorResult result)
    {
        if (state.Bill != result.Bill || state.Status is not (IntentStatus.Confirming or IntentStatus.Stopping))
            return Turn.NoChange;

        if (result.Captured)
            return Turn.Record(new MoneyTaken()).Execute(new RecordPayment(result.Bill));

        return state.Status == IntentStatus.Stopping
            ? Close(result.Bill)
            : Turn.NoChange;
    }

    private static Turn Close(Bill bill) => Turn.Record(new ChargeClosed(bill)).Execute(new ConfirmNoCharge(bill));

    public static IntentState Evolve(IntentState state, IntentEvent fact) => fact switch
    {
        ChargeStarted started => new(started.Bill, IntentStatus.Confirming),
        StopRequested => state with { Status = IntentStatus.Stopping },
        MoneyTaken => state with { Status = IntentStatus.Captured },
        ChargeClosed closed => new(closed.Bill, IntentStatus.Closed)
    };
}
