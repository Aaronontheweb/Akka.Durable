# Starting a workflow from an entity

Part of the [Akka.Durable guide](../README.md#guide).

An entity can record a start with its own events. Give the workflow an explicit name in `Define` and choose a run ID from the decision. A retry reaches the same run. The host checks the target and its dependencies before accepting the decision.

Use `CollectInvoice.Definition.Start(runId, input)` when the start acknowledgement is enough. To use the workflow's outcome, issue an effect and register its start in the definition constructor with `effects:`.

```csharp
effects: e => e
    .WorkflowEffect((StartCollection effect) =>
            CollectInvoice.Definition.StartWithOutcome(new WorkflowId(effect.RunId), effect.Input),
        answer: (effect, outcome) => new CollectionEnded(effect.RunId, outcome))
```

The effect stays pending until the workflow has an outcome. Handle `CollectionEnded` in `OnOutcome`.

## Send a signal

Use `Of(id).Signal(signal)` to record a signal. The workflow accepts only its own signal type. Work uses its delivery ID as the signal ID, so retries do not insert extra signals.

```csharp
ctx.Then(RemindInvoice.Definition.Of(campaignId).Signal(close,
    whenNotStarted: SignalWhenNotStarted.Acknowledge));
```

The default, `Retry`, keeps the signal pending when the target has yet to start. Use `Acknowledge` when an absent run is an expected result. For example, imported invoices may have no reminder campaign. A campaign that starts later should check whether the invoice is still open.

## Order two requests

To send a stop signal and then ask an entity to stop, map the delivery status to an outcome. Include this handler in the same `effects:` argument.

```csharp
effects: e => e
    .Effect((EffectContext target, StopCollection effect) =>
            target.Signal(CollectInvoice.Definition.Of(new WorkflowId(effect.RunId)),
                effect.Signal, SignalWhenNotStarted.Acknowledge),
        answer: (_, status) => new StopDelivered(status))
```

An accepted or parked status confirms the signal is in the inbox. Issue the next ask when `OnOutcome` handles `StopDelivered`.
