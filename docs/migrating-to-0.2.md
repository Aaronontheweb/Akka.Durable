# Migrate from 0.1.0-alpha.11 to 0.2

Part of the [Akka.Durable guide](../README.md#guide).

## Replace entity effects with work

| In 0.1.0-alpha.11 | In 0.2.0-alpha.3 |
|---|---|
| Effect record, entity `IEffectHandler` and `AddEffectHandler` | Call an ordinary DI service with `Work<…>.Call`. Put the call in a decision with `Then`. |
| `Execute` or `Run` in an entity decision | Use `Call` and `Then`. Use `ctx.Then(work)` when there is no event to write. |
| Answer command returned by a handler | Return a typed result from the service. Decide it in a named static `then:` continuation. Remove the answer case from the command union. |
| Entity definition's `GaveUp` mapper | Give each bounded call a named static `gaveUp:` continuation. It can take a `WorkGiveUpReason`. |
| `EffectDelivery` in an entity handler | Pass `Durable.Delivery` to a service parameter of type `WorkDelivery`. Its ID stays the same across tries. Pass `Durable.Token` for cancellation. |
| State reads in a handler to see if a try still makes sense | Pass a named static `@while:` guard. It receives the current state before each try. |
| Time guards in a handler | Pass `notAfter:`. The last allowed time is inclusive. |
| Retry policy on the entity handler registration | Pass the retry policy on the call. Bounded policies require `gaveUp:`. |
| `Send` to an entity or `Tell` from a decision | Use a typed `Ask` for an entity command that declares `IReplies`, or `Signal` for a workflow signal. Use `Call` for another service or destination. |
| `.Uses(workflow)`, `.Start(workflow, …)` and `.Notify(workflow, …)` on a decision | Remove `.Uses`. Host the workflow with `WithDurableWorkflow`. Record `workflow.Start(id, input)` or `workflow.Of(id).Signal(signal)` with `Then`. |
| `.Cancel(workflow, …)` from an entity decision | Send a case from the workflow's signal union. Chain the next action from the signal's continuation when order matters. |
| `EntityOptions.EffectTimeout` | Use `EntityOptions.WorkTimeout`. It applies to each try. |
| `WorkflowDefinition` initializer named `Start` | Put the workflow sequence in `Run`. `Start(id, input)` creates work for an entity to start a workflow. |
| Workflow handler registered with `AddEffectHandler` | Register the service in DI. Call it with `ctx.Call` and pass the retry policy on the call. |
| `EffectMoved`, `EffectObserved`, `EffectStage` and `CauseKind.EffectAnswer` | Use `WorkMoved`, `WorkObserved`, `WorkStage` and `CauseKind.WorkAnswer`. |

`Ask` and `Tell` on refs used by application code still work. The table applies to work returned by a decision.

## Convert one call

The old decision writes an event and issues an effect. Its handler returns an answer command.

```csharp
ctx.Persist(new ReceiptRequested(receipt.Id))
    .Execute(new SendReceipt(receipt.Id, receipt.Address));

services.AddEffectHandler<SendReceipt, ReceiptCommand, SendReceiptHandler>(Retry.Every(TimeSpan.FromSeconds(5), 2));
```

The new decision passes the ID and address directly. The ID also identifies the outstanding request in the continuation. These strings use the built-in work value encoding.

```csharp
using ReceiptWork = Akka.Durable.Work<ReceiptState, ReceiptCommand, ReceiptEvent>;
using ReceiptContext = Akka.Durable.DecisionContext<ReceiptState, ReceiptCommand, ReceiptEvent>;
using ReceiptDecision = Akka.Durable.Decision<ReceiptCommand, ReceiptEvent>;

ctx.Persist(new ReceiptRequested(receipt.Id))
    .Then(ReceiptWork.Call((IReceiptSender sender) =>
            sender.SendAsync(receipt.Id, receipt.Address, Durable.Token),
        Retry.Every(TimeSpan.FromSeconds(5), 2), with: receipt.Id, @while: StillRequested, notAfter: cutoff,
        then: OnSent, gaveUp: OnSendFailed));

static bool StillRequested(ReceiptState state, string id) => state.PendingReceiptId == id;

static ReceiptDecision OnSent(ReceiptState state, string id, ReceiptContext ctx) =>
    StillRequested(state, id) ? ctx.Persist(new ReceiptSent(id)) : ctx.Ignore();

static ReceiptDecision OnSendFailed(ReceiptState state, WorkGiveUpReason reason, string id,
    ReceiptContext ctx) =>
    StillRequested(state, id) ? ctx.Persist(new ReceiptFailed(id, reason.ToString())) : ctx.Ignore();
```

Register `IReceiptSender` with DI. Pin `SendAsync` with `[DurableOperation("receipts.send.v1")]` on the service contract if it needs a stable name. Pin a continuation with `[DurableContinuation("receipts.sent.v1")]` the same way. Keep the method signature stable when moving a pin.

The framework stores standalone enum call arguments and `with:` values. It stores the enum type and underlying number. Keep the type and the numbers already in your journal, or use a clean store for those records. Recovery fails if it cannot resolve the type or find the stored value.

For a pure test, get the work with `decision.WorkItems()`. Call `item.Inspect()` and read `StoredCall.BusinessArguments` for the business values. Use `StoredCall.Arguments` to include the injected token and delivery slots. Call `item.Answer(state, ctx)` or `item.GiveUp(state, ctx, reason)` to check the next decision.

## Move an alpha.2 workflow to durable await

Keep the input, outside signal cases and outcome union. Put the sequence in an `async Durable<TOutcome> Run` method on a `Workflow<TInput, TSignal, TOutcome>` class. Put I/O in `ctx.Call` and use the timed `Wait` overload for business dates. Move the cancel case into the signal union.

This alpha.2 slice waits for a notice that the invoice is paid. The table decides how to finish. `Waiting`, `Paid` and `Settled` are cases in the old state, fact and outcome types.

```csharp
static WorkList<InvoiceFact> Work(InvoiceState state, WorkContext<InvoiceInput, InvoiceFact> ctx) =>
    ctx.Nothing();

static Transition<InvoiceState, InvoiceOutcome> Decide(
    InvoiceState state, InvoiceFact fact, DecideContext<InvoiceInput, InvoiceState, InvoiceOutcome> ctx) =>
    (state, fact) switch
    {
        (Waiting, Paid paid) => ctx.Finish(new Settled(paid.PaymentId)),
    };
```

In durable await, put that wait and its outcome in the same method.

```csharp
public readonly union InvoiceSignal(Paid);

public sealed class AwaitPayment : Workflow<InvoiceInput, InvoiceSignal, InvoiceOutcome>
{
    public static readonly WorkflowType<InvoiceInput, InvoiceSignal, InvoiceOutcome> Definition =
        Define<AwaitPayment>("await-invoice-payment");

    protected override async Durable<InvoiceOutcome> Run(InvoiceInput input, WorkflowContext<InvoiceSignal> ctx) =>
        (await ctx.Wait()) switch
        {
            Paid paid => new Settled(paid.PaymentId),
        };
}
```

Pass the typed address to `WithDurableWorkflow`. Register call services with DI and remove `AddWorkflowEffectHandler` registrations. Move retry and give-up decisions to each `ctx.Call`. Use `WorkDelivery` with `Durable.Delivery` for a stable call ID. Replace a ref from `IWorkflowRefs.Get(id)` with `Definition.Ref(system, id)`. Replace `Notify(fact)` with `Signal(signal, signalId)`. Use `Work.Start` with `then:` when an entity needs the workflow outcome. See the [workflow tutorial](workflow-tutorial.md) for a run that also performs calls.

In F#, derive from `FSharpWorkflow` and write `Run` with `durable { }`. Keep the signal and outcome as F# discriminated unions. See [Write a workflow in F#](workflows-in-fsharp.md).

Remove the `Aaron.Akka.Durable.Streams` package reference. Its last version is 0.2.0-alpha.2. Core now includes the same `Akka.Durable.Streams` namespace.

For a workflow Streams stage, pass `id => Definition.Ref(system, id)` instead of `IWorkflowRefs`. `Notify` takes an ID, a typed signal and a stable signal ID. It emits `WorkflowSignalStatus`. The workflow takes an accepted signal from the inbox at its next wait. `Until` and `Watch` now report `WorkflowRunStatus<TOutcome>`.

Alpha.3 removes the alpha.2 workflow engine and its `durable-wf-*` serializers. Drain alpha.2 runs on alpha.2 before cutover. Start new runs with clean workflow storage. Include the old workflow journals, snapshots and reminder rows in the storage cutover. Alpha.3 cannot recover those runs. To upgrade the code of a run started by the new engine, see [Workflow versioning](workflow-versioning.md).

## Stored data

Pending 0.1 entity effect records do not recover in 0.2. Drain pending work while the application is still on 0.1, or reset the affected data before starting 0.2. Stop writers before switching versions.

Draining completes delivery. It does not remove the old records from the journal. Recovery must start from data the new version can read. With test data, reset the affected journals, snapshots and reminder rows together. To keep domain history, export the domain data you need and rebuild the entity in a new store before cutting over. Check that the rebuilt state matches the old state. Keep application event manifests stable when reusing the events.
