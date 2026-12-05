# Effects

Part of the [Akka.Durable guide](../README.md#guide).

A decision does outside work through effects. Effects run after the decision's events are journaled, in the order the decision lists them. `Decide` itself stays pure: it only returns the effects as data.

## `Execute`: the normal way

Use `Execute` for outside work: a call to a service, a mail, a message to another system. Take the invoice's reminder mail:

```csharp
// The effect. A plain record. It is journaled, so it has a manifest.
[AkkaSerializable(Manifest = "mail-reminder-v1")]
public sealed record MailReminder([property: AkkaField(0)] string Recipient) : IInvoiceProtocol;

// The handler. The only code that touches the mail server.
public sealed class MailReminderHandler(IInvoiceMailer mailer) : IEffectHandler<MailReminder, InvoiceCommand>
{
    public async Task<InvoiceCommand> HandleAsync(MailReminder effect, EffectDelivery delivery, CancellationToken ct) =>
        await mailer.DeliverAsync(effect.Recipient, ct) ? new ReminderDelivered() : new ReminderBounced();
}

// At startup.
services.AddEffectHandler<MailReminder, InvoiceCommand, MailReminderHandler>();

// On the invoice's definition. The command Decide gets when the mail gets no answer.
GaveUp: g => new ReminderNotSent(g.Reason),

// In Decide, in the Issued block.
SendReminder => ctx.None().Execute(new MailReminder(s.Recipient)),
ReminderDelivered => ctx.None().Schedule("reminder", TimeSpan.FromDays(30), new SendReminder()),
ReminderBounced => ctx.None(),                     // no more reminders
ReminderNotSent => ctx.None().Schedule("reminder", TimeSpan.FromHours(1), new SendReminder()),
```

In every other state a late answer is ignored. See [How to structure a decider](state-commands-events-and-replies.md#how-to-structure-a-decider).

This is what `Execute` promises:

- **It is recorded.** The effect is journaled in the same write as the decision's events. Both are stored, or neither is.
- **Without a retry policy, it is attempted once.** The handler runs after the write, in a fresh DI scope, within `EntityOptions.EffectTimeout`. The entity does not wait for it: it keeps handling commands. With a policy, see [Retry policies](#retry-policies-the-outbox).
- **`Decide` hears how it ended.** It gets exactly one command: the handler's answer, or the give-up. The give-up is the command that `GaveUp` on the definition returns. It comes with a reason:

  | Reason | When |
  |---|---|
  | `Failed` | The handler threw, or it answered with nothing. |
  | `TimedOut` | The handler ran past `EffectTimeout`. |
  | `Interrupted` | The process stopped, or the entity restarted, after the effect was journaled and before its answer was. |

  The answer or the give-up is journaled in the same write as the decision on it. After a crash, the next incarnation decides the `Interrupted` give-up before any other command.
- **Without a policy, the library never runs it again.** A give-up does not mean the work did not happen: a mail can go out and its answer be lost. `Decide` chooses what to do: ask again, look the result up, or ask a person. To ask again, issue a new `Execute` from the arm for the give-up.

A handler that has nothing to tell `Decide` implements `IEffectHandler<TEffect>`. It is acknowledged when it returns, and `Decide` gets nothing. A failure still reaches `Decide` as the give-up:

```csharp
public sealed class PublishPaymentHandler(IBus bus) : IEffectHandler<PublishPayment>
{
    public Task HandleAsync(PublishPayment effect, EffectDelivery delivery, CancellationToken ct) =>
        bus.PublishAsync(effect, messageId: delivery.Id.Value, ct);
}

services.AddEffectHandler<PublishPayment, PublishPaymentHandler>();
```

`delivery.Id` is the effect's id, for example `invoices/inv-42/1187`. It is the same however often you read it, also after a restart. Pass it as an idempotency key to a service that accepts one. A new `Execute` is a new effect with a new id.

The rules for setting it up are checked early:

- An entity that issues an effect has `GaveUp` on its definition. Without it, the host does not start, and the error names the entity type and the argument to add. The host sees the mistake from a handler that answers with the entity's command type. When all the handlers of the entity have no answer, the host cannot see it. The first `Execute` is then refused before anything is written.
- Each effect type has exactly one handler, registered with `AddEffectHandler`. A second registration throws at startup.
- An entity effect needs a serializer of its own, because it is journaled. The host checks this at startup. See [Serialization](serialization.md).
- An effect type with no handler registered at all is refused at its first `Execute`, before anything is written. The entity logs an error that names the `AddEffectHandler<...>` call to add, and restarts. The same happens to an effect whose handler answers with the command type of another entity.

[Effects with outcomes](effects-with-outcomes.md) shows the two halves of a decision around an `Execute` in detail.

### One `GaveUp` for all the effects

`GaveUp` is one function for the entity, not one for each effect. `WorkGaveUp.Work` is the effect that got no answer. One command can carry it, and `Decide` matches on it where it cares:

```csharp
// A command case. Work holds the effect that got no answer.
[AkkaSerializable(Manifest = "invoice-effect-gave-up-v1")]
public sealed record EffectGaveUp(
    [property: AkkaField(0)] object Work,
    [property: AkkaField(1)] GaveUpReason Reason) : IInvoiceProtocol;

// On the invoice's definition.
GaveUp: g => new EffectGaveUp(g.Work, g.Reason),

// In Decide, in the Issued block. The one effect this state cares about.
EffectGaveUp { Work: MailReminder } =>
    ctx.None().Schedule("reminder", TimeSpan.FromHours(1), new SendReminder()),

// In NotHere, the blanket arm of every state. Every other give-up.
EffectGaveUp => ctx.Ignore(),
```

The function can also choose the command itself, with a `switch` on `g.Work`. A workflow's definition has a `GaveUp` function too, for its work: see [Workflows](workflows.md).

## Use a service method as the handler

A service method can handle a recorded effect. The same outbox, retry policy, timeout, and acknowledgment rules apply. Register the service in DI and bind the method once at startup. Each attempt resolves the service from its own scope.

```csharp
services.AddEffectMethod<ExternalSystems, WriteInvoiceRow, InvoiceCommand>(
    Invoice.WriteRow, retry);
```

In the [renewal sample](../samples/RenewalBilling/Invoice.cs), `WriteRow` writes the invoice row and returns the typed `RowWritten` command. A method returning `Task` can acknowledge a delivery without producing a command. The journal holds the effect data and its policy. A recovered delivery looks up the method by effect type.

## Retry policies: the outbox

A handler registered with a retry policy is run again until one attempt is acknowledged, or until the policy runs out. This is at least once. An attempt can do its work and lose its answer, so the handler can run more than once for one effect: it must be safe to repeat. Registering a handler with a policy is your statement that it is.

```csharp
services.AddEffectHandler<PublishPayment, PublishPaymentHandler>(
    Retry.UntilAcknowledged(first: TimeSpan.FromSeconds(1), max: TimeSpan.FromMinutes(5)));

services.AddEffectHandler<ChargeCard, InvoiceCommand, ChargeCardHandler>(
    Retry.Backoff(first: TimeSpan.FromSeconds(2), max: TimeSpan.FromMinutes(1), attempts: 6));
```

| Policy | Wait before attempt n+1 | Ends |
|---|---|---|
| `Retry.Every(every, attempts)` | `every` | after `attempts` |
| `Retry.Backoff(first, max, attempts)` | `min(first × 2^(n−1), max)` | after `attempts` |
| `Retry.UntilAcknowledged(first, max)` | as `Backoff` | never |

- `attempts` counts every attempt, the first included. It must be at least 2.
- Waits must be positive, and `first` must not be greater than `max`. A value that is not valid throws `ArgumentOutOfRangeException` where you register the handler, which is at startup.
- There are no defaults without numbers, no jitter and no filter on exceptions. A failed attempt is an exception, a time-out, or an answer with nothing in it. An answer is never retried, because a decline is an answer: to ask for a retry, throw.
- The policy is written once for each effect type, where the handler is registered. `Execute(effect)` takes no policy, so `Decide` says nothing about delivery. For a different policy in another case, use a second effect type.
- The policy is journaled with each effect, so a pending effect keeps the promise made when it was issued, also after a deployment.

What the library does:

- Each attempt after the first is journaled before it runs, so a restart does not reset the count.
- While the entity runs, the wait between attempts is a timer. Between attempts the effect is not in flight: the entity handles other commands, and it can be passivated.
- One durable reminder for each entity wakes it after a crash, a passivation or a shard move, so the next attempt happens without anyone sending it a message. It is stored before the write that leaves the first effect pending, and again before a write whose effect is due earlier than the stored wake. If it cannot be stored, nothing is written and the command fails. It is removed when nothing is pending.
- When a limited policy runs out, `Decide` gets the give-up with `GaveUpReason.RetriesExhausted`. `WorkGaveUp.Attempts` says how many attempts were made, and `Error` holds the last failure.
- An answer from an earlier attempt that arrives late is dropped. `Decide` gets one answer or one give-up for each effect.
- `delivery.Id` is the same on every attempt. `delivery.Attempt` counts from 1. Give `delivery.Id.Value` to the other system as the idempotency key, so a repeated attempt is not applied twice.

A workflow's work uses the same policies, registered the same way: `AddEffectHandler<ChargeCard, CheckoutFact, ChargeCardHandler>(Retry.Backoff(...))`. The workflow keeps the attempts in its own journal and waits on its own reminder, and a move to another state ends the retries. See [Retry policies on work](workflows.md#retry-policies-on-work).

There is no order between effects. To do one thing after another, issue the second effect from the answer to the first.

### Do not build it by hand

Before the outbox, an entity that had to deliver a message kept delivery flags in its state, with a retry timer and an acknowledge command:

```csharp
// Do not do this. In the block of the Paid state:
PostToLedger => ctx.Persist(new LedgerPostingPending(s.Amount))
    .Schedule("ledger-retry", TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1), new RetryLedgerPosting()),
RetryLedgerPosting when s.LedgerPending => ctx.None().Run<ILedger>((ledger, ct) => ledger.PostAsync(s.Amount, ct)),
LedgerPostingAcknowledged => ctx.Persist(new LedgerPostingDelivered()).CancelTimer("ledger-retry"),
```

The library already does this. Issue the effect with `Execute`, and register its handler with `Retry.UntilAcknowledged`.

## `Run`: cheap work you can lose

`Run` is not recorded: no journal row, no redelivery, no answer for `Decide`, and it is lost in a crash. If you need delivery guaranteed, write an effect handler and use `Execute`.

`Run` takes a lambda against one service, inline in `Decide`. There is no effect record, no handler and no second arm:

```csharp
// In the Issued block.
SendReminder => ctx.None().Run<IInvoiceMailer>((mailer, ct) => mailer.RemindAsync(ct)),
```

If the mail server is down, a warning is logged and the invoice never knows.

`Run` is awaited in place, so everything after it in the chain waits for it. This reply leaves only after the read model is written, and the caller can read what it wrote:

```csharp
// In the Issued block.
RecordPayment p when p.Amount == s.Total =>
    ctx.Persist(new PaymentRecorded(p.Amount))
        .Run<IInvoiceReadModel>((model, ct) => model.MarkPaidAsync(ctx.EntityId, ct))
        .Reply(p, new PaymentAccepted()),
```

If the write fails, it is logged and the reply still goes out. An `Execute` in the same place does not hold the reply: the reply leaves at once, while the handler is still running. The reply then means "recorded", not "done".

Use `Run` when nothing in the entity depends on the result and losing one is acceptable: a cache invalidation, a metric. If you want to know whether a `Run` succeeded, it is an `Execute`.

## `Tell` and `Send`

`Tell` sends a message to an actor, and `Send` sends a command to another entity (see [Talking to other entities](talking-to-other-entities.md)). Neither is recorded. A `Send` gets the target's reply through `Accepts`, but a send lost in a crash is not sent again. To tell another entity a fact that must not be lost, write an effect handler that sends it and use `Execute`.

| | Recorded | Attempts | `Decide` gets |
|---|---|---|---|
| `Execute`, handler without a policy | yes, with the decision's events | one | the answer, or a give-up: `Failed`, `TimedOut`, `Interrupted` |
| `Execute`, handler with a policy (the outbox) | yes, with the decision's events | until acknowledged or the policy ends | the answer, or a give-up: `RetriesExhausted` |
| `Start` of a workflow | yes, with the decision's events | until answered | nothing |
| `Run` | no | one, best effort | nothing |
| `Tell` | no | one, best effort | nothing |
| `Send` | no | one, best effort | the reply, through `Accepts` |

## In tests

`Execute` is data, so a test compares it by value. `Run` holds a lambda, so a test can only see that one was issued:

```csharp
// Run: only its type.
DeciderScenario.For(Invoice.Definition)
    .Given(issued)
    .When(new SendReminder())
    .ThenEffects(typeof(RunEffect));

// Execute: the effect itself, and each way it can end.
DeciderScenario.For(Invoice.Definition)
    .Given(issued)
    .When(new SendReminder())
    .ThenExecuted(new MailReminder("billing@example.com"));

DeciderScenario.For(Invoice.Definition)
    .Given(issued)
    .WhenGaveUp(new MailReminder("billing@example.com"), GaveUpReason.Interrupted)
    .ThenEffects(typeof(ScheduleEffect));

// The handler is a plain class. EffectDelivery has a public constructor.
var handler = new MailReminderHandler(new FakeInvoiceMailer(delivers: false));
var delivery = new EffectDelivery(new EffectId("invoices/inv-1/7", 7), Attempt: 1);
Assert.True(await handler.HandleAsync(new MailReminder("billing@example.com"), delivery, ct) is ReminderBounced);
```

---

Next: [Effects with outcomes](effects-with-outcomes.md)
