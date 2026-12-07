# Step workflows (prototype)

A step workflow is a durable entity that stores its current step, entry ID and data. A step runs a service call or waits for a time. A signal can arrive during either.

## Declare a flow

Declare the steps as parameterless static methods on the type that declares `start:`. Use one alias for `Step<TData, TOutcome>`. Publish the definition as `StepFlow<TInput, TOutcome>`. The compiler infers the data type from `start:`.

```csharp
using Step = Akka.Durable.Steps.Step<BillingData, string>;

// Inside the flow's declaring type.
public static readonly StepFlow<string, string> Definition =
    Flow.Define("billing", start: (string invoice) => Go.To(Reserve, new BillingData(invoice)));

static Step Reserve() => Step
    .Call((IBillingService service, BillingData d) => service.Reserve(d.Invoice, Durable.Token))
    .Then((d, number) => Go.To(Announce, d with { Number = number }));
```

The host calls each step method once when it builds the definition. Keep the declarations and handlers pure. The call expression gives the runtime the operation and its arguments. The service runs in a DI scope. Use `gaveUp:` with a bounded policy such as `Retry.Once`.

Handlers get the current data, the arrival when there is one, and an optional `StepContext` with `Now`. `Go.To` passes a step method and the data for the next entry. `Go.Stay` keeps the entry and its work. Equal data adds no event. `Go.Finish` stores the outcome. Starting the same ID again returns its current status or its stored outcome.

## Handle signals and time

Use `.On<TSignal>(...)` or `.Ignore<TSignal>()` on a step. Use `InEveryStep` for shared handlers. A step can override a shared handler. `IgnoreWhen<TSignal>` runs first in every step. Place the remaining arrivals in a handler or an explicit ignore. You can give `IgnoreWhen` an `otherwise:` handler. Use `.Signals<TUnion>()` to check all cases of a C# signal union, even cases that do not appear in any handler.

Give each signal an ID. Retry a failed delivery with the same ID. A move or a change to data stores the ID with the event. If a signal leaves the data equal, a redelivery can run the handler again. Calls and wakes carry the entry ID. A late arrival for an old entry drops.

Use `Step.WaitUntil(d => d.DueAt).Then(...)` for a timed wait. When a call answer leads to a wait, the run records the answer, stores the reminder, then writes the move. A reminder failure sends the run into backoff. On recovery, the current handler gets the stored answer. If a signal caused the move, its sender gets no acknowledgement and sends it again. The reminder store holds the timer.

## Host and test

Register service contracts and the payload serializers. Configure Akka.Persistence and Akka.Reminders. Add `WithStepFlow(Definition)` to the Akka.Hosting builder, with `ShardedHosting` when using sharding. For local reminders, use `DurableEntityReminderResolver`.

Use `Definition.At(system, new WorkflowId(id))` to get a run reference. Call `StartAsync`, `SignalAsync`, `GetStatusAsync` or `WaitForStatusAsync`. To test a handler without a host, use `Flow.Test(Definition).At(Reserve, data).Answer(17).ShouldMoveTo(Announce)`.

Use `[Durable("stable-name")]` to keep a step name across a CLR rename. `DurableSurface` checks stored step names, step kinds and answer types. Keep old service operations available until their calls drain. A run at a missing step enters recovery backoff. Register `AddDurableEntityRecoveryHealthCheck()` to see it.

See the [billing run](../tests/Akka.Durable.Tests/Steps/BillingFlow.cs) and [card charge](../tests/Akka.Durable.Tests/Steps/CardChargeFlow.cs) for complete definitions.
