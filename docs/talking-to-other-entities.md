# Talking to other entities

Part of the [Akka.Durable guide](../README.md#guide).

Use `At(id)` on the target entity's definition to address it from a decision. The request commits with the sending entity's events. Host both entity types with `WithDurableEntity`.

```csharp
ctx.Persist(new PaymentSent(payment))
    .Then(Invoice.Definition.At(payment.InvoiceId).Ask(new RecordPayment(payment.Amount)));
```

Use the sending entity's work alias when the result needs a continuation. The command binds the continuation's reply type.

```csharp
PaymentWork.Ask(Invoice.Definition.At(payment.InvoiceId), new RecordPayment(payment.Amount),
    Retry.Once, then: OnRecorded, gaveUp: OnPaymentUnconfirmed);
```

The target can receive the command again when the sender uses a retry policy. Include a business key in the command so the target can recognize a repeat. When a continuation receives a reply such as `TryAgain`, return `ctx.RetryLater()` to try the same request again under its policy.
