# Issue and pay an invoice

Part of the [Akka.Durable guide](../README.md#guide).

An invoice starts in `Draft`. An `IssueInvoice` command starts a recipient check. A successful check issues the invoice. Once a payment covers the invoice, the invoice enters `Paid`.

## Record the check with the request

Add the effect and its outcomes as records. Put the outcome cases in their own union. Register the effect in the definition constructor with `effects:`.

```csharp
public sealed record VerifyRecipient(IssueInvoice Request);
public sealed record RecipientChecked(IssueInvoice Request, LookupReply Result);
public sealed record RecipientCheckFailed(IssueInvoice Request, WorkGiveUpReason Reason);

public readonly union InvoiceOutcome(RecipientChecked, RecipientCheckFailed);

// In the entity constructor
effects: e => e
    .Effect((EffectContext context, IRecipientDirectory directory, VerifyRecipient effect) =>
            directory.LookupAsync(effect.Request.Recipient, context.Token),
        answer: (effect, result) => new RecipientChecked(effect.Request, result),
        gaveUp: (effect, failure) => new RecipientCheckFailed(effect.Request, failure.Reason),
        retry: Retry.Once)
```

Register the service with DI and bind a serializer for the effect. Host the invoice with `WithDurableEntity` and configure Akka.Reminders.

## Decide what the result means

```csharp
// Arms of the (state, command) switch in Decide
(Draft, IssueInvoice request) => ctx.Persist(new VerificationStarted(request))
    .Then(Work.Issue(new VerifyRecipient(request))),
```

Pass `OnOutcome` to the definition. It decides what to do with the result in the current state.

```csharp
// Arms of the (state, outcome) switch in OnOutcome
(Verifying, RecipientChecked { Request: var request, Result: Known }) =>
    ctx.Persist(new InvoiceIssued(request.Total, request.Recipient, ctx.UtcNow))
        .Reply(request, new InvoiceAccepted(ctx.EntityId)),
(Verifying, RecipientChecked { Request: var request, Result: Unknown unknown }) =>
    ctx.Persist(new VerificationFailed(unknown.Reason))
        .Reply(request, new InvoiceRejected(unknown.Reason)),
(Verifying, RecipientCheckFailed failed) =>
    ctx.Persist(new VerificationFailed(failed.Reason.ToString()))
        .Reply(failed.Request, new InvoiceRejected(failed.Reason.ToString())),
(_, RecipientChecked or RecipientCheckFailed) => ctx.Ignore(),
```

`Evolve` enters `Verifying` on `VerificationStarted`, enters `Issued` on `InvoiceIssued` and returns to `Draft` on `VerificationFailed`. A caller that loses its connection can read the invoice state by ID.

## Apply a payment

The next command is `RecordPayment`. When the amount matches the balance, the decision writes `PaymentRecorded` and confirms the payment. The matching arm is small.

```csharp
(Issued invoice, RecordPayment payment) when payment.Amount == invoice.Total =>
    ctx.Persist(new PaymentRecorded(payment.Amount))
        .Reply(payment, new PaymentAccepted()),
```

Give the command a payment ID when it can arrive more than once. Make an already recorded payment return its prior acknowledgement. Recover the state by applying the events in order. The directory is called only while a work request is pending.
