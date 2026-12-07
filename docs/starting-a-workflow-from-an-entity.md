# Starting a workflow from an entity

Part of the [Akka.Durable guide](../README.md#guide).

An entity can record the start of a workflow with its own events. Use an ID that comes from the decision. A retry reaches the same run. The host checks that the target and its dependencies are available before it accepts the decision.

```csharp
using InvoiceWork = Akka.Durable.Work<InvoiceState, InvoiceCommand, InvoiceEvent>;

ctx.Persist(new CollectionRequested(attempt))
    .Then(InvoiceWork.Start(CollectInvoice.Definition, runId, input, then: CollectionEnded));
```

`CollectionEnded` is a named static continuation. It takes the current invoice state, the typed `CollectionOutcome` and the decision context. The start stays pending until the workflow has an outcome. Use `CollectInvoice.Definition.Start(runId, input)` when the acknowledgement of the start is enough.

## Send a signal

Use `Of(id).Signal(signal)` to record a signal. The workflow accepts only its own signal type. Work uses its delivery ID as the signal ID, so retries do not insert extra signals.

```csharp
ctx.Then(RemindInvoice.Definition.Of(campaignId).Signal(close,
    whenNotStarted: SignalWhenNotStarted.Acknowledge));
```

The default, `Retry`, keeps the signal pending when the target has yet to start. Use `Acknowledge` when an absent run is an expected result. For example, imported invoices may have no reminder campaign. A campaign that starts later should check whether the invoice is still open.

## Order two requests

To send a stop signal and then ask the intent to stop, record the ask in the signal's named continuation.

```csharp
ctx.Then(InvoiceWork.Signal(CollectInvoice.Definition.Of(runId), stop,
    then: StopIntentAfterSignal, whenNotStarted: SignalWhenNotStarted.Acknowledge));
```

`stop` has the type `CollectionSignal`. `StopIntentAfterSignal` receives a `WorkflowSignalStatus`. An acceptance means the signal is durably in the inbox. A `Parked` result also confirms the signal is stored. The run can consume it at a wait after it resumes. A closed workflow also settles a signal. If you need to act on the result of the whole workflow, use the outcome continuation from `Start`.
