# Workflows

Durable await is obsolete and is removed in 0.2.0-beta.1. See [Step workflows](step-workflows.md).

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

Choose an ID that stays the same when a start is retried. Include an attempt number when the same invoice can have several runs. A run ID starts once. A repeated start returns `AlreadyRunning`, `AlreadyParked` or `AlreadyFinished<TOutcome>`.

```csharp
var run = CollectInvoice.Definition.Ref(system, new WorkflowId(invoiceNumber));
await run.Start(input, ct);
await run.Signal(new VoidRequested(reason, operatorId), signalId: voidId, cancellationToken: ct);
var status = await run.GetStatusAsync(ct);
```

Pass the same signal ID if you retry delivery. The run stores accepted signals in its inbox. A duplicate ID returns `Duplicate`. A parked run stores new signals, keeps one entry per ID and returns `Parked`. It consumes its held signals after release. A fresh signal for a finished run returns `Closed`. A signal addressed to a run that has yet to start returns `NotStarted` and writes nothing. See [Starting a workflow from an entity](starting-a-workflow-from-an-entity.md) for the entity outbox policy.

## Read progress

`GetStatusAsync` reports the current step, operation and description. `PendingCall` names the call at the current step, including when `Wait(handle)` is waiting for its answer. `NextWake` gives the earliest active reminder time. `History` contains committed answers in step order. `ConsumedSignals` lists the IDs of the signals a step consumed. A finished run reports its outcome. A parked run reports the replay error and its step. `WaitForStatusAsync` waits for a matching live status. `WatchStatusAsync` streams snapshots through the finished snapshot. `WaitForOutcome` returns the finished outcome. Use `AcceptStepKeyAsync` when an operator verifies a key mismatch for one run. See [Workflow versioning](workflow-versioning.md).

## Name a service call

Put `[Durable("name")]` on the method of the service contract that the workflow calls.

```csharp
public interface IInvoiceReports
{
    [Durable("invoice.report-failure.v1")]
    Task SendFailure(string invoice, WorkDelivery delivery, CancellationToken token);
}
```

Both `ctx.Call` and `ctx.Start` use the name and signature on replay. Without the attribute, the key uses the CLR type and method name. Status and errors can show the stored call expression. The host checks for duplicate durable names at startup. See [Workflow versioning](workflow-versioning.md) before changing a call that runs may have recorded.

## Wait on a service call

Use `ctx.Start` when the workflow needs to read signals while a call runs or retries. Keep the handle and wait on it again after a signal or deadline.

```csharp
var report = ctx.Start(() => reports.SendFailure(input.Invoice, Durable.Delivery, Durable.Token), ReportPolicy);
var paid = false;
while (true)
{
    switch (await ctx.Wait(report))
    {
        case WorkflowCallAnswered<Done>:
            return paid ? (InvoiceOutcome)new InvoicePaid() : new FailureReported();
        case WorkflowSignal<InvoiceSignal> signal:
            paid |= signal.Signal switch
            {
                PaymentSucceeded => true,
                VoidRequested => false,
            };
            if (paid && !input.IsFinalReport)
            {
                await report.Stop();
                return new InvoicePaid();
            }
            break;
        case WorkflowDeadline:
            break;
    }
}
```

In this slice the workflow keeps a final report running until delivery succeeds. It stops a report for an intermediate failure after a payment succeeds.

Use `ctx.Wait(report, until: deadline)` to wait for a date as well. A signal or deadline leaves the call running. The call answer stays at the step where `ctx.Start` ran. A signal or deadline that wins takes its own step. An answer returned by `Wait` takes no extra step.

Await `report.Stop()` to stop retries. For a pending call, the workflow removes the call's wake and records the stop. If the call already answered, the stop completes immediately. An attempt already sent can still do its work. The workflow drops its late answer. A wait after an explicit stop fails with the call's step number.

When `Run` returns, the workflow stops any unanswered call that it waited on and still holds open. A refused removal fails the operation. Await a wait on each handle before returning from `Run`.

In F#, use `let handle = ctx.Start(fun () -> ...)` and `match! ctx.Wait(handle) with` inside `durable { }`. The cases are `CallWaitResult.Answered`, `CallWaitResult.Signal` and `CallWaitResult.Deadline`. Use `let! _ = handle.Stop()` to stop retries.

See [Migrate to 0.2](migrating-to-0.2.md#move-an-alpha2-workflow-to-durable-await) to move an alpha.2 workflow.

Next: [Workflow tutorial](workflow-tutorial.md).
