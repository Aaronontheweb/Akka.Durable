# Workflows

Part of the [Akka.Durable guide](../README.md#guide).

A workflow is a process with an end. It starts with one input, performs steps and returns an outcome. It can stop and resume on another process. An entity owns business state and decides what each command means. A workflow chooses when to send the next command.

## Define and host a run

For F# records, unions and the `durable { }` computation expression, see [Write a workflow in F#](workflows-in-fsharp.md).

Derive from `Workflow<TInput, TSignal, TOutcome>`. Use a C# union for `TSignal`. Write `Run` as an `async Durable<TOutcome>` method. Inject application services in the constructor. Declare a typed address with `Define<YourWorkflow>()`. Pass a stable name if you want to rename the class later.

```csharp
public static readonly WorkflowType<CollectionInput, CollectionSignal, CollectionOutcome> Definition =
    Define<CollectInvoice>("invoice-collection");
```

Register the application services, their message serializers and the workflow in Akka.Hosting.

```csharp
akka.WithDurableWorkflow(CollectInvoice.Definition);
```

The host needs an Akka.Persistence journal. Steps that wait for time or retry work also need Akka.Reminders. In a local host, configure the `DurableEntityReminderResolver`. Pass `new ShardedHosting { Role = "billing" }` to run in a shard region. Bind serializers for the input, signals, outcome and any custom step answers. A closed union and each case need a serializer. Common scalar answers use the framework serializer.

## Address a run

Choose an ID that stays the same when a start is retried. Include an attempt number when the same invoice can have several runs. A run ID starts once. A repeated start returns its current start status or its finished outcome.

```csharp
var run = CollectInvoice.Definition.Ref(system, new WorkflowId(invoiceNumber));
await run.Start(input, ct);
await run.Signal(new VoidRequested(reason, operatorId), signalId: voidId, cancellationToken: ct);
var status = await run.GetStatusAsync(ct);
```

Pass the same signal ID if you retry delivery. The run stores accepted signals in its inbox. A duplicate ID returns `Duplicate`. A fresh signal for a finished run returns `Closed`. A signal addressed to a run that has yet to start returns `NotStarted` and writes nothing. See [Starting a workflow from an entity](starting-a-workflow-from-an-entity.md) for the entity outbox policy.

## Read progress

`GetStatusAsync` reports the current step, operation and description. `PendingCall` names the outstanding service call. `NextWake` gives the active reminder time. `History` contains committed answers in step order. `ConsumedSignals` lists the IDs of the signals a step consumed. A finished run reports its outcome. A parked run reports the replay error and its step. `WaitForStatusAsync` waits for a matching live status. `WatchStatusAsync` streams snapshots through the finished snapshot. `WaitForOutcome` returns the finished outcome.

See [Migrate to 0.2](migrating-to-0.2.md#move-an-alpha2-workflow-to-durable-await) to move an alpha.2 workflow.

Next: [Workflow tutorial](workflow-tutorial.md).
