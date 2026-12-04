using Akka.Durable;
using Turn = Akka.Durable.Handled<RenewalBilling.InvoiceCommand, RenewalBilling.InvoiceEvent>;

namespace RenewalBilling;

public static class Invoice
{
    public static Turn Decide(InvoiceState state, InvoiceCommand command, EntityId id) => command switch
    {
        Issue issue => IssueCardInvoice(state, issue, id),
        RowWritten row => AfterRowWrite(state, row),
        RequestVoid request => Void(state, request),
        RecordPayment payment => ApplyPayment(state, payment),
        ConfirmNoCharge closed => ApplyClose(state, closed)
    };

    private static Turn IssueCardInvoice(InvoiceState state, Issue issue, EntityId id)
    {
        if (state.Status != InvoiceStatus.Missing)
            return Turn.NoChange.Reply(issue, new IssueReply(state.Bill == issue.Bill));
        if (issue.Bill.Invoice != id.Value || issue.Bill.Cents <= 0 || string.IsNullOrWhiteSpace(issue.Bill.Attempt))
            return Turn.NoChange.Reply(issue, new IssueReply(false));

        return Turn.Record(new InvoiceIssued(issue.Bill))
            .Execute(new WriteInvoiceRow(issue.Bill))
            .Reply(issue, new IssueReply(true));
    }

    internal static Task<InvoiceCommand> WriteRow(ExternalSystems rows, WriteInvoiceRow work,
        EffectDelivery delivery, CancellationToken ct)
    {
        rows.Write(work);
        return Task.FromResult<InvoiceCommand>(new RowWritten(work.Bill));
    }

    private static Turn AfterRowWrite(InvoiceState current, RowWritten row) =>
        current.Status == InvoiceStatus.Issued && current.Bill == row.Bill
            ? Turn.Record(new CollectionRequested())
                .Start(CardCollection.Flow.Definition, new WorkflowId(row.Bill.Invoice), row.Bill)
            : Turn.NoChange;

    private static Turn Void(InvoiceState state, RequestVoid request)
    {
        if (state.Bill != request.Bill) return Turn.NoChange.Reply(request, new VoidReply(VoidStatus.Refused));
        return state.Status switch
        {
            // Only this invoice can authorize the first charge. Its row is still outstanding.
            InvoiceStatus.Issued => Turn.Record(new InvoiceVoided()).Reply(request, new VoidReply(VoidStatus.Voided)),
            InvoiceStatus.Collecting => Turn.Record(new VoidHeld())
                .Execute(new NotifyCollection(request.Bill.Invoice, new VoidRequested()))
                .Reply(request, new VoidReply(VoidStatus.PendingProcessorOutcome)),
            InvoiceStatus.VoidPending => Turn.NoChange.Reply(request, new VoidReply(VoidStatus.PendingProcessorOutcome)),
            InvoiceStatus.Voided => Turn.NoChange.Reply(request, new VoidReply(VoidStatus.Voided)),
            _ => Turn.NoChange.Reply(request, new VoidReply(VoidStatus.Refused))
        };
    }

    private static Turn ApplyPayment(InvoiceState state, RecordPayment payment)
    {
        if (state.Bill != payment.Bill || state.Status is not (InvoiceStatus.Collecting or InvoiceStatus.VoidPending))
            return Turn.NoChange.Reply(payment, new Ack(state.Bill == payment.Bill && state.Status == InvoiceStatus.Paid));

        return Turn.Record(new PaymentRecorded())
            .Execute(new GrantPaidTerm(payment.Bill))
            .Execute(new NotifyCollection(payment.Bill.Invoice, new Paid()))
            .Reply(payment, new Ack(true));
    }

    private static Turn ApplyClose(InvoiceState state, ConfirmNoCharge closed) =>
        state.Bill == closed.Bill && state.Status == InvoiceStatus.VoidPending
            ? Turn.Record(new InvoiceVoided()).Execute(new NotifyCollection(closed.Bill.Invoice, new ClosedWithoutCharge()))
                .Reply(closed, new Ack(true))
            : Turn.NoChange.Reply(closed, new Ack(state.Bill == closed.Bill && state.Status == InvoiceStatus.Voided));

    public static InvoiceState Evolve(InvoiceState state, InvoiceEvent fact) => fact switch
    {
        InvoiceIssued issued => new(issued.Bill, InvoiceStatus.Issued),
        CollectionRequested => state with { Status = InvoiceStatus.Collecting },
        VoidHeld => state with { Status = InvoiceStatus.VoidPending },
        PaymentRecorded => state with { Status = InvoiceStatus.Paid },
        InvoiceVoided => state with { Status = InvoiceStatus.Voided }
    };
}
