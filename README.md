# Akka.Durable

> [!NOTE]
> Akka.Durable is a proof of concept, not an official Akka.NET project. It is published as `Aaron.Akka.Durable` because the `Akka.*` NuGet prefix is reserved for official Akka.NET packages. Expect breaking changes between releases.

Akka.Durable gives you event-sourced entities on Akka.NET. Define their behavior with pure `Decide` and `Evolve` functions, describe outside work as effect records, then send commands through typed references. The runtime handles persistence, recovery, and routing in local or clustered deployments. Callers can wait for an entity's state, or watch it, without polling.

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

An invoice can check a recipient before it is issued. The decision records the request and the effect together. Register effects only in the definition constructor with `effects:`. This registration maps the result to an outcome that goes to `OnOutcome`.

```csharp
public sealed record VerifyRecipient(IssueInvoice Request);

// In the entity constructor
effects: e => e
    .Effect((IRecipientDirectory directory, VerifyRecipient effect) =>
            directory.LookupAsync(effect.Request.Recipient, Durable.Token),
        answer: (effect, result) => new RecipientChecked(effect.Request, result),
        gaveUp: (effect, failure) => new RecipientCheckFailed(effect.Request, failure.Reason),
        retry: Retry.Once)

// In Decide
ctx.Persist(new VerificationStarted(issue))
    .Then(Work.Issue(new VerifyRecipient(issue)));
```

Declare the outcome type on the entity definition. Register the service with DI and bind a serializer for the effect. See the [invoice tutorial](docs/invoice-tutorial.md) for the next decision.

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

You get the current state first, then a snapshot after each write that holds events, after the entity applies the write. Every snapshot carries the journal's sequence number as the version of the state, and a slow reader of the stream gets the newest one. This is a live, best-effort push held in memory: nothing is journaled, a state can be missed while the entity restarts or moves, and a reaction that must happen belongs in recorded work. See [Waiting for a state, and watching it](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/reading-state.md#waiting-for-a-state-and-watching-it).

## You do not need to build an outbox. Akka.Durable has one.

```csharp
ctx.Persist(new InvoicePaid(payment))
    .Then(Work.Issue(new PublishPayment(payment.Id)));
```

The effect and the event commit together. The default policy retries until the handler succeeds. Give the receiver the stable ID in `Durable.Delivery.Id` so it can recognize retries. See [Work and outcomes](docs/work-and-continuations.md).

## Run a durable workflow

A step workflow keeps its current step as a record. On entry it can issue work or set a durable wait. Answers, outside signals and wakes can move the run to another step or finish it. See [Step workflows](docs/step-workflows.md).

Use the same `Step<TCase>` method for one entry work item (`enter:`) or several (`enterAll:`). When an entity needs an outcome from a workflow signal, pass both `delivered:` and `notDelivered:`.

In tests, use `.Start(workflow, id, initialStep)` to check an entity's start decision. Set the hosted test clock with `AdvanceClockTo` before starting a run to control its first wait.

## Feed a stream. Start a workflow per element.

Install `Aaron.Akka.Durable` to use the Akka.Streams stages for entity refs and durable run refs. Import the `Akka.Durable.Streams` namespace. Each flow bounds its work with `parallelism` and `timeout`. A deadline that passes is an answer, `TimedOut`, and not a stream failure. Every output carries its input.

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

`orders` is a `Source<OrderMessage, NotUsed>`. Resolve `checkouts` with `id => Checkout.Definition.Ref(system, id)`. `Start` emits once the start is stored. It does not wait for the workflow to finish.

- `DurableFlow.Ask` sends a command to an entity and emits its reply.
- `DurableFlow.Notify` sends a signal with a stable ID and emits its inbox delivery status.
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

Upgrading an application from 0.1.0-alpha.11? See [Migrate to 0.2](docs/migrating-to-0.2.md).

| Package | Contents |
|---|---|
| `Aaron.Akka.Durable` | Durable entities, workflows, Akka.Hosting integration, and flows and sources in the `Akka.Durable.Streams` namespace. |
| `Aaron.Akka.Durable.FSharp` | F# workflow helpers and workflow payload serialization. |
| `Aaron.Akka.Durable.TestKit` | Decision tests and stored work checks for any test framework |
| `Aaron.Akka.Durable.TestKit.Xunit` | Hosted xUnit v3 tests and SQLite journal fixtures |

## Guide

The rest of the documentation is in [`docs/`](https://github.com/Aaronontheweb/Akka.Durable/tree/dev/docs), one topic per page. Read it in this order:

| Page | What it covers |
|---|---|
| [Build your first C# entity](docs/first-entity.md) | Write, host and test a shipment entity with two effects. |
| [State, commands, events, and replies](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/state-commands-events-and-replies.md) | How to declare an entity's state, commands, events and replies, and what a decision can do. |
| [Invoice tutorial](docs/invoice-tutorial.md) | Issue an invoice and record a payment. |
| [Work and outcomes](docs/work-and-continuations.md) | Effect records, retry policies, outcomes and pending work. |
| [Calling services](docs/effects.md) | Record a service call with an entity's events. |
| [Continuing from an outcome](docs/effects-with-outcomes.md) | Decide on the answer or give-up of a call. |
| [Talking to other entities](docs/talking-to-other-entities.md) | Send a durable typed ask from a decision. |
| [Starting a workflow from an entity](docs/starting-a-workflow-from-an-entity.md) | Deliver starts and signals from a decision. |
| [Entity versioning](docs/entity-versioning.md) | Evolve journal data and check an old writer against a new reader. |
| [Serialization](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/serialization.md) | What is serialized, and how to change stored types safely. |
| [Hosting](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/hosting.md) | Local and sharded hosting, passivation and shard count. |
| [Sending commands](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/sending-commands.md) | Entity refs, `Ask` and `Tell`, and entity IDs inside messages. |
| [Reading state](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/reading-state.md) | State-aware refs, and what a state read sees. |
| [Waiting for a state, and watching it](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/reading-state.md#waiting-for-a-state-and-watching-it) | `WaitForStateAsync` and `WatchStateAsync`, and what a state subscription guarantees. |
| [Step workflows](docs/step-workflows.md) | Define, start and test a workflow whose steps are records. |
| [Workflows](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/workflows.md) | Start, signal and inspect a durable run. |
| [Workflow tutorial](docs/workflow-tutorial.md) | Collect a card payment through a workflow. |
| [Write an entity in F#](docs/entities-in-fsharp.md) | Define an entity and handle effect outcomes with F# unions. |
| [Write a workflow in F#](docs/workflows-in-fsharp.md) | Write durable workflows with native F# signals and outcomes. |
| [Workflow versioning](docs/workflow-versioning.md) | Keep old runs replayable as the workflow changes. |
| [Workflow rules](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/workflow-rules.md) | Rules for writing a workflow that stays correct across restarts. |
| [Streams](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/streams.md) | Akka.Streams stages for entities and workflows: `Start`, `Ask`, `Notify`, `Until` and `Watch`. Bounded, and a missed deadline is an answer. |
| [Testing](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/testing.md) | Decisions as plain functions, and the hosted TestKit. |
| [Check for stored work breaks](docs/version-break-checks.md) | Approve effect records and replay workflow paths in tests. |
| [Observing what entities do](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/observing-what-entities-do.md) | A read-only observer for telemetry and an audit trail, and the event stream publisher. |
| [Headers beside a command](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/headers-beside-a-command.md) | Request and trace IDs that travel with commands and recorded work. |
| [Audit trail sample](https://github.com/Aaronontheweb/Akka.Durable/tree/dev/samples/AuditTrail) | A small web application that records who did each thing across two entities and a timer, with no audit code in the entities. |
| [Status and direction](https://github.com/Aaronontheweb/Akka.Durable/blob/dev/docs/status.md) | What works today and what is not done yet. |
