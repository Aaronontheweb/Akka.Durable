# Akka.Durable

> [!NOTE]
> Akka.Durable is a proof of concept, not an official Akka.NET project. It is published as `Aaron.Akka.Durable` because the `Akka.*` NuGet prefix is reserved for official Akka.NET packages. Expect breaking changes between releases.

Akka.Durable gives you event-sourced entities on Akka.NET. Define their behavior with pure `Decide` and `Evolve` functions, keep the impure work in effect handlers, then send commands through typed references. The runtime handles persistence, recovery, and routing in local or clustered deployments. Callers can wait for an entity's state, or watch it, without polling.

## Inject it. Send a message.

**Entity reference factories are .NET DI services.** Call `AddDurableEntities()` at startup, then inject `IEntityRefs<InvoiceCommand>` into any controller, hosted service, or application service:

```csharp
public sealed class BillingService(IEntityRefs<InvoiceCommand> invoices)
{
    public Task<IssueReply> IssueAsync(EntityId id, CancellationToken ct) =>
        invoices.Get(id).Ask(new IssueInvoice(250m, "billing@example.com"), ct);

    public void Remind(EntityId id) =>
        invoices.Get(id).Tell(new SendReminder());
}
```

That's the caller API: choose an ID, send a command, get its declared reply type. The first message creates or recovers the entity. The same calls work with local hosting and Cluster Sharding. [Register and host the entity](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/hosting.md) once at startup.

## Define its behavior

Here is the `Invoice` behind those calls. Issuing an invoice runs a `VerifyRecipient` effect, and its answer comes back as a command. This is the state that handles it:

```csharp
public static InvoiceDecision Decide(InvoiceState state, InvoiceCommand command, InvoiceContext ctx) =>
    state switch
    {
        // ... Draft: IssueInvoice persists VerificationStarted and issues the VerifyRecipient effect.
        Verifying v => command switch
        {
            // The answer to VerifyRecipient arrives as a command.
            // v.Request is the IssueInvoice we are still answering.
            RecipientVerified =>
                ctx.Persist(new InvoiceIssued(v.Request.Total, v.Request.Recipient, ctx.UtcNow))
                    .Schedule("reminder", TimeSpan.FromDays(30), new SendReminder())
                    .Reply(v.Request, new InvoiceAccepted(ctx.EntityId)),
            RecipientRejected r =>
                ctx.Persist(new VerificationFailed(r.Reason))
                    .Reply(v.Request, new InvoiceRejected(r.Reason)),
            _ => NotHere(command, ctx),   // refused or ignored: it does not belong here
        },
        // ... Issued and Paid have the same shape.
    };
```

Every state looks like this: see the [complete invoice](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/state-commands-events-and-replies.md#how-to-structure-a-decider).

`VerifyRecipient` is the effect: a plain record, journaled in the same write as `VerificationStarted`. The definition puts the invoice together. Its `GaveUp` is the command `Decide` gets when the directory gives no answer:

```csharp
[AkkaSerializable(Manifest = "verify-recipient-v1")]
public sealed record VerifyRecipient([property: AkkaField(0)] string Recipient) : IInvoiceProtocol;

public static readonly EntityDefinition<InvoiceState, InvoiceCommand, InvoiceEvent> Definition =
    new(new EntityTypeName("invoices"), _ => new Draft(), Decide, Evolve,
        GaveUp: g => new RecipientRejected($"directory: {g.Reason}"));
```

The only impure code is the effect's handler, which Akka.Durable resolves from a fresh DI scope when the effect runs. The handler's second type argument says what kind of answer it produces, here a command that goes back through `Decide`:

```csharp
public sealed class VerifyRecipientHandler(IRecipientDirectory directory)
    : IEffectHandler<VerifyRecipient, InvoiceCommand>
{
    public async Task<InvoiceCommand> HandleAsync(
        VerifyRecipient effect,
        EffectDelivery delivery,
        CancellationToken ct) =>
        await directory.LookupAsync(effect.Recipient, ct) switch
        {
            Known => new RecipientVerified(),
            Unknown u => new RecipientRejected(u.Reason),
        };
}

// at startup, next to the other services
services.AddEffectHandler<VerifyRecipient, InvoiceCommand, VerifyRecipientHandler>();
```

The [state, command, event, and reply declarations](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/state-commands-events-and-replies.md) are in the guide. You write the domain functions and the handlers; Akka.Durable supplies the actor.

The calling surface is small: `IEntityRef` sends commands, and `IDurableEntityRef` adds state reads:

```csharp
public interface IEntityRef<in TCommand>
{
    EntityId Id { get; }

    void Tell(TCommand command, IActorRef? sender = null);

    Task<TReply> Ask<TReply>(
        IReplies<TCommand, TReply> command,
        CancellationToken cancellationToken = default) where TReply : notnull;
}

public interface IDurableEntityRef<in TCommand, TState, TEvent> : IEntityRef<TCommand>
{
    Task<StateSnapshot<TState>> GetStateAsync(CancellationToken cancellationToken = default);

    Task<StateSnapshot<TState>> WaitForStateAsync(
        Func<TState, bool> until,
        CancellationToken cancellationToken);

    IAsyncEnumerable<StateSnapshot<TState>> WatchStateAsync(
        CancellationToken cancellationToken = default);
}
```

`Ask` infers its reply type from the command. `GetStateAsync` returns the committed state and its journal sequence number. **Both reference factories can be injected:** use `IEntityRefs<InvoiceCommand>` for messaging, or `IDurableEntityRefs<InvoiceCommand, InvoiceState, InvoiceEvent>` for messaging plus state reads. Both are registered by `AddDurableEntities()`. The registry is keyed by command type, so each entity type must have its own command type.

To react to a change, do not read the state in a loop. Wait for the state, or watch it:

```csharp
// In a request handler: wait at most five seconds for the payment.
using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
limit.CancelAfter(TimeSpan.FromSeconds(5));

// Throws OperationCanceledException at the limit.
var paid = await invoices.Get(id).WaitForStateAsync(s => s is Paid, limit.Token);

// In a status stream: the current state first, then each new one.
await foreach (var snapshot in invoices.Get(id).WatchStateAsync(ct))
    await WriteStatusAsync(snapshot.State, snapshot.SequenceNr, ct);
```

You get the current state first, then a snapshot after each write that holds events, once its `Run` effects have finished. Every snapshot carries the journal's sequence number as the version of the state, and a slow reader of the stream gets the newest one. This is a live, best-effort push held in memory: nothing is journaled, a state can be missed while the entity restarts or moves, and a reaction that must happen belongs in an effect. Workflow refs have the same two calls, and `WaitForOutcome` is built on the wait. See [Waiting for a state, and watching it](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/reading-state.md#waiting-for-a-state-and-watching-it).

## You do not need to build an outbox. Akka.Durable has one.

```csharp
// In Decide:
ctx.Persist(new PaymentRecorded(p.Amount))
    .Execute(new PublishPayment(ctx.EntityId, p.Amount));

services.AddEffectHandler<PublishPayment, PublishPaymentHandler>(
    Retry.UntilAcknowledged(
        TimeSpan.FromSeconds(1),
        TimeSpan.FromMinutes(5)));

public sealed class PublishPaymentHandler(IBus bus)
    : IEffectHandler<PublishPayment>
{
    /* ... */
}
```

`PublishPayment` is recorded in the same journal write as `PaymentRecorded`, and its handler runs at least once, after a crash too, until it returns without throwing; it can run more than once, so it must be safe to repeat.

See [Effects](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/effects.md) for the other retry policies, and for `Execute` without a policy, which is attempted once and tells `Decide` how it ended. A workflow's work takes the same policies from the same registration: see [Workflows](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/workflows.md#retry-policies-on-work).

## Feed a stream. Start a workflow per element.

`Aaron.Akka.Durable.Streams` puts Akka.Streams stages over the refs. Every stage is bounded: you give it a `parallelism` and a `timeout`. A deadline that passes is an answer, `TimedOut`, and not a stream failure. Every output carries its input.

```csharp
orders
    .Via(DurableFlow.Start(
        checkouts,
        (OrderMessage m) => (new WorkflowId(m.Order), new PlaceOrder(m.Order, m.Total)),
        parallelism: 8,
        timeout: TimeSpan.FromSeconds(5)))
    .RunForeach(r =>
    {
        // No answer in time does not mean the start failed. The id comes from the order,
        // so sending the order through again reaches the same workflow.
        if (r.Answer is TimedOut or Failed)
            retry(r.Input);
    }, materializer);
```

`orders` is a `Source<OrderMessage, NotUsed>`: your queue. `Start` emits once the start is stored. It does not wait for the workflow to finish.

- `DurableFlow.Ask` sends a command to an entity and emits its reply.
- `DurableFlow.Notify` sends a fact to a running workflow and emits whether it was taken.
- `DurableFlow.Until` waits until an entity's state, or a workflow's status, satisfies a condition. Use it after `Start` to wait for a short workflow.
- `DurableSource.Watch` is one entity's or one workflow's state as a source.

There is no fire and forget. See [Streams](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/streams.md) for each stage, what a timed-out answer means, and why the stream is not durable.

## Getting started

Install the .NET 11 SDK pinned in `global.json`, then run:

```sh
dotnet restore
dotnet build
dotnet test
```

The solution targets `net11.0` and enables preview C# features (C# 15 unions are used throughout). Package versions are managed centrally; Akka.NET packages are pinned to 1.6.0-beta8, including Akka.Reminders.

| Package | Contents |
|---|---|
| `Aaron.Akka.Durable` | Entity definitions, decisions and effects, entity refs, the entity runtime, and Akka.Hosting integration. Everything is in the `Akka.Durable` namespace. |
| `Aaron.Akka.Durable.Streams` | Akka.Streams flows and sources over the refs: start workflows, ask entities, notify workflows, wait for a state, and watch it. In the `Akka.Durable.Streams` namespace. |
| `Aaron.Akka.Durable.TestKit` | Test helpers built on Akka.Hosting.TestKit, in the `Akka.Durable.TestKit` namespace |

## Try the workflow authoring draft locally

Follow [one renewal invoice through collection and recovery](samples/RenewalBilling/README.md).
The sample runs the invoice, payment intent and card workflow in one process with SQLite. Its C# recovery tests kill the process while the payment result is unknown and check the customer's paid term after restart.

| Tutorial | What you can try |
|---|---|
| [Await a typed signal or entity reply](docs/await-workflows.md) | Choose a checkpoint, ask an entity a question, and handle signals accepted before settlement. |
| [Call a child workflow](docs/child-workflows.md) | Start by a stable id and read the child's recorded outcome after the parent recovers. |
| [Run a temporary workflow](docs/temporary-workflows.md) | Coordinate an import preview in memory, with a bounded signal inbox and a cancellation token. |
| [Compiler checks](docs/await-compiler-checks.md) | See which mistakes the draft diagnoses in a durable phase. |

## Guide

The rest of the documentation is in [`docs/`](https://github.com/Aaronontheweb/Akka.Durable/tree/dev/docs), one topic per page. Read it in this order:

| Page | What it covers |
|---|---|
| [State, commands, events, and replies](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/state-commands-events-and-replies.md) | How to declare an entity's state, commands, events and replies, and what a decision can do. |
| [Effects](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/effects.md) | `Execute`, the normal way to do outside work, retry policies (the outbox), and the light forms `Run`, `Tell` and `Send`. |
| [Effects with outcomes](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/effects-with-outcomes.md) | Effect handlers, answers and give-ups, for work whose result the entity decides on. |
| [Talking to other entities](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/talking-to-other-entities.md) | `Send` and `Accepts`, for one entity that drives another. |
| [Starting a workflow from an entity](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/starting-a-workflow-from-an-entity.md) | `Uses`, and `Start`, `Notify` and `Cancel` from a decision. |
| [Serialization](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/serialization.md) | What is serialized, and how to change stored types safely. |
| [Hosting](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/hosting.md) | Local and sharded hosting, passivation and shard count. |
| [Sending commands](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/sending-commands.md) | Entity refs, `Ask` and `Tell`, and entity IDs inside messages. |
| [Reading state](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/reading-state.md) | State-aware refs, and what a state read sees. |
| [Waiting for a state, and watching it](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/reading-state.md#waiting-for-a-state-and-watching-it) | `WaitForStateAsync` and `WatchStateAsync`, and what a state subscription guarantees. |
| [Workflows](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/workflows.md) | Finite processes that start once and end with an outcome: states, work, retry policies on work, the fact table, and workflow refs. |
| [Workflow rules](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/workflow-rules.md) | Rules for writing a workflow that stays correct across restarts. |
| [Streams](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/streams.md) | Akka.Streams stages for entities and workflows: `Start`, `Ask`, `Notify`, `Until` and `Watch`. Bounded, and a missed deadline is an answer. |
| [Testing](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/testing.md) | Decisions as plain functions, and the hosted TestKit. |
| [Observing what entities do](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/observing-what-entities-do.md) | A read-only observer for telemetry and an audit trail, and the event stream publisher. |
| [Headers beside a command](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/headers-beside-a-command.md) | Opaque headers that travel beside a command, are stored with recorded effects, and are restored before an effect handler runs: a request id for an audit trail or a trace. |
| [Audit trail sample](https://github.com/Aaronontheweb/Akka.Durable/tree/dev/samples/AuditTrail) | A small web application that records who did each thing across two entities and a timer, with no audit code in the entities. |
| [Status and direction](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/status.md) | What works today and what is not done yet. |
