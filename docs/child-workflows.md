# Calling another workflow

Part of the [Akka.Durable guide](../README.md#guide).

A workflow can start another workflow and use its outcome in a decision. Both workflows have their own id, journal and lifetime. This page uses a shipment release that depends on a warehouse stock check. The stock check waits for a count and decides if the warehouse has enough units to ship.

## Define the child

The warehouse sends `StockCounted` to the stock check's workflow ref. The stock check compares the count to its original request and records one outcome.

```csharp
public static readonly WorkflowDefinition<CheckStock, AwaitingCount, StockFact, StockOutcome> StockCheck = new(
    new WorkflowTypeName("stock-checks"),
    Start: _ => new AwaitingCount(),
    Work: (_, ctx) => ctx.Nothing(),
    Decide: (_, fact, ctx) => fact switch
    {
        StockCounted count when count.Units >= ctx.Input.Units => ctx.Finish(new StockAvailable()),
        StockCounted count => ctx.Finish(new StockShort(ctx.Input.Units - count.Units)),
        StopStockCheck => ctx.Finish(new StockCheckCancelled()),
    },
    Cancel: _ => new StopStockCheck(),
    GaveUp: _ => new StopStockCheck());
```

## Start it and observe the outcome

The parent chooses the child id from the shipment id. It repeats an unacknowledged start with this same id and input. Only the first accepted start begins a run. A repeat receives `AlreadyRunning` or `AlreadyFinished<TOutcome>` for the original run, even if the repeat carries different input. Use a new id only for a new business operation. Include a durable attempt number if one shipment can have several distinct stock checks.

`ObserveChild` reads the child's current status in one call. A finished child's status carries its stored outcome. If the check is pending, the parent uses `Again(delay)` to read it later. The delay lives in the parent's reminder, so a passivated parent can wake up and read again.

```csharp
public static readonly WorkflowDefinition<ReleaseShipment, ReleaseState, ReleaseFact, ShipmentDecision> Release = new(
    new WorkflowTypeName("shipment-releases"),
    Start: _ => new OpeningStockCheck(),
    Work: (state, ctx) => state switch
    {
        OpeningStockCheck => ctx.StartChild(StockCheck, CheckOf(ctx.Input), new CheckStock(ctx.Input.Units),
            reply => reply switch
            {
                Started or AlreadyRunning => new StockCheckOpened(),
                AlreadyFinished<StockOutcome> done => new StockChecked(done.Outcome),
            }),
        ReadingStockCheck => ctx.ObserveChild(StockCheck, CheckOf(ctx.Input), status => status switch
        {
            WorkflowFinished<StockOutcome> done => new StockChecked(done.Outcome),
            WorkflowRunning<AwaitingCount> or WorkflowNotStarted => new StockCheckPending(),
        }),
    },
    Decide: (_, fact, ctx) => fact switch
    {
        StockCheckOpened => ctx.Next(new ReadingStockCheck()),
        StockCheckPending or StockCheckUnavailable => ctx.Again(TimeSpan.FromSeconds(3)),
        StockChecked check => ctx.Finish(new ShipmentDecision(check.Outcome is StockAvailable)),
        ReleaseCancelled => ctx.Finish(new ShipmentDecision(false)),
    },
    Cancel: _ => new ReleaseCancelled(),
    GaveUp: g => new StockCheckUnavailable(g.Reason));

public static WorkflowId CheckOf(ReleaseShipment shipment) => new($"stock-{shipment.Shipment}");
```

Host both definitions in the same actor system, with `AddDurableEntities` and Akka.Reminders as for any workflow. Register serializers for the workflows' own data. The [compiled sample](../tests/Akka.Durable.Tests/Docs/ChildWorkflowDocSample.cs) includes the records, unions and serializer. The [hosting tests](../tests/Akka.Durable.Tests/Hosting/ChildWorkflowSpecs.cs) run both workflows and recover them from their journals.

```csharp
akka.WithCustomSerializer(StockCheckSampleSerializer.CreateSerializerDetails)
    .WithDurableWorkflow(StockCheck)
    .WithDurableWorkflow(Release);
```

## When a call gets no answer

Each start or observation is one piece of work, subject to the parent's `EffectTimeout` and the usual rules for [holding facts](workflows.md). A failure, time-out, or interruption goes through `GaveUp`. In this example the parent tries again after a delay, in the same state and using the same child id. While it waits between calls, the parent can handle other facts, including cancellation.

Suppose the child starts, the parent loses the start reply, and the child finishes while the parent is stopped. After the parent recovers, it repeats the start with the original id. The child returns `AlreadyFinished` with its recorded outcome, and the parent's decision records the shipment release. If the parent was already in `ReadingStockCheck`, its next read finds that same stored outcome.

The three-second delay is the shipment example's policy. A workflow can use a different interval or give up after a deadline. Cancelling or finishing the parent leaves the child's lifetime under its own definition.

## Call a child from an await phase

An [await workflow](await-workflows.md) can use the same child definition. The parent can start and
read the child in one phase. A start whose reply is missing can be repeated with the same id and input.

```csharp
var childId = CheckOf(flow.Input);
var started = await flow.StartChild(StockCheck, childId, new CheckStock(flow.Input.Units));

if (started.Value is WorkflowUnanswered failure)
{
    await flow.DelayUntil(failure.ObservedAt + TimeSpan.FromSeconds(3));
    return flow.Next(new OpeningStockCheck());
}

var observed = await flow.ObserveChild(StockCheck, childId);
if (observed.Value is WorkflowReplied<WorkflowStatus<AwaitingCount, StockOutcome>>
    { Reply.Value: WorkflowFinished<StockOutcome> finished })
    return flow.Finish(new ShipmentDecision(finished.Outcome is StockAvailable));
```

`ObserveChild` returns one status and can also return `WorkflowUnanswered`. If the child is still
running, the parent can wait for a signal or a date before reading again. A recorded start or
observation is reused when the current phase is evaluated again, even if the child has since moved
to a new state. To call an await workflow as the child, pass its `Definition`. A running observation
then carries an `AwaitWorkflowState`. Pass it to the child's `Checkpoint` method to read its domain state.
