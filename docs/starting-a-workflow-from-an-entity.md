# Starting a workflow from an entity

Part of the [Akka.Durable guide](../README.md#guide).

An entity can record a start with its own events. Give the workflow an explicit name and choose a run ID from the decision. A retry reaches the same run. The host checks the target and its payload before accepting the decision.

Use `CardPaymentWorkflow.Definition.Start(runId, initialStep)` when the start acknowledgement is enough. To use the workflow's outcome, issue an effect and register its start in the definition constructor with `effects:`.

```csharp
effects: e => e
    .WorkflowEffect((StartPayment effect) =>
            CardPaymentWorkflow.Definition.StartWithOutcome(new WorkflowId(effect.RunId), effect.Input),
        answer: (effect, outcome) => new PaymentEnded(effect.RunId, outcome))
```

The effect stays pending until the workflow has an outcome. Handle `PaymentEnded` in `OnOutcome`.

When the entity's outcome type is the workflow's outcome type, omit `answer:`. `OnOutcome` gets the workflow's outcome as it is.

```csharp
effects: e => e
    .WorkflowEffect((StartPayment effect) =>
        CardPaymentWorkflow.Definition.StartWithOutcome(new WorkflowId(effect.RunId), effect.Input))
```

## Send a signal

Use `Of(id).Signal(signal)` to record a signal. The workflow accepts its declared signal type. Work uses its delivery ID as the signal ID, so a retry does not decide the signal again.

```csharp
ctx.Then(CardPaymentWorkflow.Definition.Of(runId).Signal(new CancelRequested(reason),
    whenNotStarted: SignalWhenNotStarted.Acknowledge));
```

The default, `Retry`, keeps the signal pending when the target has yet to start. Use `Acknowledge` when an absent run is an expected result. For example, imported invoices may have no reminder campaign. A campaign that starts later should check whether the invoice is still open.

## Act after a signal is acknowledged

Pass both `delivered:` and `notDelivered:` when the entity needs to act on the acknowledgement. The library stores both records with the signal. `OnOutcome` gets the record selected by the status.

```csharp
ctx.Persist(new InvoiceVoided(reason))
   .Then(CardPaymentWorkflow.Definition.Of(runId).Signal(
       new CancelRequested(reason),
       whenNotStarted: SignalWhenNotStarted.Acknowledge,
       delivered: new CardPaymentStopSignalled(),
       notDelivered: new CardPaymentStopNotDelivered()));
```

| Workflow status | Record sent to `OnOutcome` |
| --- | --- |
| `Accepted` | `delivered` |
| `Duplicate` | `delivered` |
| `Closed` | `notDelivered` |
| `NotStarted` (with `SignalWhenNotStarted.Acknowledge`) | `notDelivered` |

Both records must be cases of the entity's outcome type. The decision fails before it writes if either type is wrong. Register a serializer for both records. Omit both arguments to send a signal without an outcome.

## Read the delivery status

Use the full effect form when you need the status itself, such as when `Accepted` and `Duplicate` need different actions.

```csharp
effects: e => e
    .Effect((EffectContext context, StopPayment effect) =>
            context.Signal(CardPaymentWorkflow.Definition.Of(new WorkflowId(effect.RunId)),
                effect.Signal, SignalWhenNotStarted.Acknowledge),
        answer: (_, status) => new StopDelivered(status))
```

`Accepted` means the current step decided the signal. `Duplicate` means the run already stored the signal ID.
