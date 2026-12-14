# State, commands, events, and replies

Part of the [Akka.Durable guide](../README.md#guide).

An entity definition names the type, initial state, `Decide` and `Evolve`. `Decide` takes the current state and a command. It returns a decision. `Evolve` applies one event to the state. Recovery calls `Evolve` to rebuild the state.

## Declare a command and its reply

This slice of the invoice protocol declares an operation that records a payment. Keep manifests and field numbers stable. See [Serialization](serialization.md).

```csharp
public interface IInvoiceProtocol;

[AkkaSerializable(Manifest = "invoice-record-payment-v1")]
public sealed record RecordPayment([property: AkkaField(0)] decimal Amount)
    : IInvoiceProtocol, IReplies<InvoiceCommand, PaymentReply>;

[AkkaSerializable(Manifest = "invoice-payment-recorded-v1")]
public sealed record PaymentRecorded([property: AkkaField(0)] decimal Amount) : IInvoiceProtocol;

[AkkaSerializable(Manifest = "invoice-payment-accepted-v1", AllowEmpty = true)]
public sealed record PaymentAccepted : IInvoiceProtocol;

[AkkaSerializable(Manifest = "invoice-payment-rejected-v1")]
public sealed record PaymentRejected([property: AkkaField(0)] string Reason) : IInvoiceProtocol;

[AkkaSerializable(Manifest = "invoice-payment-reply-v1")]
public readonly union PaymentReply(PaymentAccepted, PaymentRejected) : IInvoiceProtocol;
```

`IReplies<InvoiceCommand, PaymentReply>` declares the reply type for `RecordPayment`. Include `RecordPayment` in `InvoiceCommand` and `PaymentRecorded` in `InvoiceEvent`. Give the command, event and state unions their own manifests. Register a serializer for `IInvoiceProtocol`.

## Decide and apply

Match the state and command. This arm accepts a payment that matches the balance.

```csharp
(Issued invoice, RecordPayment payment) when payment.Amount == invoice.Total =>
    ctx.Persist(new PaymentRecorded(payment.Amount))
        .Reply(payment, new PaymentAccepted()),
```

`Reply` uses the command's declared reply type. Use `ctx.Reply(payment, reply)` when the decision only needs to reply. Use `ctx.Schedule(key, delay, command)` when it only needs to set a timer. The runtime sends the reply after the journal write. In `Evolve`, the corresponding arm is small.

```csharp
(Issued invoice, PaymentRecorded) => new Paid(invoice.Total),
```

Spell out the other cases. For example, payment in `Draft` or `Verifying` can return `PaymentRejected` with a reason. A command that is valid after a state change can return `ctx.Stash()`. Release it with `UnstashAll()` on the decision that makes it valid. Use `ctx.Unhandled()` for an unsupported command and `ctx.Ignore()` for a stale timer command.

Keep small decision tables in a switch on `(state, command)`. For a larger table, group decisions by state. Test accepted and refused commands for each state.

## Attach work

Use `Then` to attach recorded work. Handle its outcome in `OnOutcome`. See [Work and outcomes](work-and-continuations.md).

## Timers

Use `Schedule` to store a one-off timer in Akka.Reminders. Its command returns to `Decide`. The scheduler retries the timer until the entity handles it or cancels it. `ctx.Ignore()` also acknowledges the timer. A handler that always refuses the timer keeps it pending. The entity logs an error on every tenth refusal.

A timer with the same key replaces the earlier one. The entity stores its timers in the order of its decisions, so the last decision wins. If the timer cannot be stored, the decision fails, nothing is written, and the caller gets an error. Work that stores a timer through a service also [runs in order](work-and-continuations.md#work-runs-in-order-for-each-receiver) for its effect type, so there too the last decision's timer is stored last.

Pass an interval to `Schedule` for a recurring timer. Each occurrence keeps the scheduler's configured attempt limit. If you set `DefaultMaxDeliveryWindow` on the reminder scheduler, the window still expires a timer.

---

Next: [Calling services](effects.md)
