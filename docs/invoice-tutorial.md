# Issue and pay an invoice

Part of the [Akka.Durable guide](../README.md#guide).

An invoice starts in `Draft`. An `IssueInvoice` command starts a recipient check. A successful check issues the invoice. Once a payment covers the invoice, the invoice enters `Paid`.

## Record the check with the request

Keep the request in the state so an event can explain why verification began. The call carries the request into its continuation.

```csharp
using InvoiceWork = Akka.Durable.Work<InvoiceState, InvoiceCommand, InvoiceEvent>;

static InvoiceDecision Verify(IssueInvoice request, InvoiceContext ctx) =>
    ctx.Persist(new VerificationStarted(request))
        .Then(InvoiceWork.Call((IRecipientDirectory directory) =>
                directory.LookupAsync(request.Recipient, Durable.Token),
            Retry.Once, with: request, then: OnLookup, gaveUp: OnLookupFailed));
```

Call `Verify` from the `(Draft, IssueInvoice)` arm of `Decide`. In `Evolve`, apply `VerificationStarted` by moving from `Draft` to `Verifying`. Register `IRecipientDirectory` with DI and bind serializers for the journaled types. Host the invoice with `WithDurableEntity` and configure Akka.Reminders.

## Decide what the result means

Suppose the directory's reply has two cases, `Known` and `Unknown`. The continuation matches each state and reply. Other states ignore this verification because they represent a different part of the invoice's life.

```csharp
static InvoiceDecision OnLookup(InvoiceState state, LookupReply answer,
    IssueInvoice request, InvoiceContext ctx) =>
    (state, answer) switch
    {
        (Verifying, Known) =>
            ctx.Persist(new InvoiceIssued(request.Total, request.Recipient, ctx.UtcNow))
                .Reply(request, new InvoiceAccepted(ctx.EntityId)),
        (Verifying, Unknown unknown) =>
            ctx.Persist(new VerificationFailed(unknown.Reason))
                .Reply(request, new InvoiceRejected(unknown.Reason)),
        (Draft or Issued or Paid, Known or Unknown) => ctx.Ignore(),
    };

static InvoiceDecision OnLookupFailed(InvoiceState state, IssueInvoice request, InvoiceContext ctx) =>
    OnLookup(state, new Unknown("Directory unavailable"), request, ctx);
```

`Evolve` applies `InvoiceIssued` by entering `Issued`. It applies `VerificationFailed` by returning to `Draft`. Only the continuation calls `Reply` on this path. An in-flight ask belongs to the live caller. A caller that loses its connection can read the invoice state by ID.

## Apply a payment

The next command is `RecordPayment`. When the amount matches the balance, the decision writes `PaymentRecorded` and confirms the payment. The matching arm is small.

```csharp
(Issued invoice, RecordPayment payment) when payment.Amount == invoice.Total =>
    ctx.Persist(new PaymentRecorded(payment.Amount))
        .Reply(payment, new PaymentAccepted()),
```

Give the command a payment ID when it can arrive more than once. Make an already recorded payment return its prior acknowledgement. Recover the state by applying the events in order. The directory is called only while a work request is pending.
