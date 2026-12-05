# Headers beside a command

Part of the [Akka.Durable guide](../README.md#guide).

A header is a small string that travels beside a command. Use it to carry a request ID or trace ID. Your commands and events keep their existing types.

## What a header is

A header is a key and a value, both strings. The library does not know what they mean. Your application decides.

Keep them small and stable: ids. Do not put secrets, tokens, large values or personal data in them. The library stores headers in the journal with each work request. The headers stay in the journal for as long as the work record does.

## The propagator

Three things are yours to write: where headers come from, where they go back to, and how a timer is marked. One interface covers all three. The third member has an empty default, so most propagators leave it out:

```csharp
public interface IHeaderPropagator
{
    // Called on the caller's thread at every send of a command. Add what should travel beside it.
    void Inject(IDictionary<string, string> headers);

    // Called just before the library runs your code on behalf of a command that carried headers.
    IDisposable Restore(IReadOnlyDictionary<string, string> headers);

    // A timer of the entity fired. Add the headers that the decision it starts should carry.
    void InjectForTimer(EntityTypeName entityType, EntityId entityId, string key, IDictionary<string, string> headers) { }
}
```

Register it with one line:

```csharp
builder.Services.AddDurableHeaderPropagator<RequestIdPropagator>();
```

A propagator is a singleton, and one instance serves many threads. Register several if you need them. All of them are called, in the order they were registered, and their headers are merged. When two add the same key, the one registered later wins. An entry with a null value is ignored.

A propagator that throws never fails a send, a timer or a work attempt. The library logs a warning, leaves out what that propagator would have added, and carries on.

An `AsyncLocal<string?>` is the usual place to keep a header. `Inject` reads it, and `Restore` sets it. The example at the end of this page does that.

## When headers are injected, carried, stored and restored

**Injected.** Every send of a command from outside the library asks the propagators for headers: `Tell` and `Ask` on an entity ref, and `Start`, `Notify` and `Cancel` on a workflow ref. `Inject` runs on the caller's thread, so a request-scoped `AsyncLocal` is still in place.

If no propagator is registered, or none adds anything, the command is sent exactly as before. The message is the bare command.

**Carried.** When there are headers, the command travels in one library message beside them, inside the same envelope. The entity unwraps it and decides on the command as usual. The sender is unchanged, so `Ask` replies work as before. Every node on this version understands it, whether or not it has a propagator.

**Passed on.** Typed `Ask`, `Start` and `Signal` carry the headers of the issuing decision to the target. The continuation of any work request inherits those headers. Work issued by that continuation carries the same headers.

**Stored.** A work request keeps its headers in the same journal write as the decision's events. A snapshot keeps them with the pending work.

**Restored.** Each attempt calls `Restore` with the work request's stored headers. It disposes the result when the attempt finishes. An `AsyncLocal` that it sets is available to the service and to the code that service calls. After a restart, the next attempt uses the recovered headers.

**Marked at a timer.** A timer's command starts without headers. When the timer fires, `InjectForTimer` can add headers to the new decision. Library reminders use keys that start with `durable-` and do not call this hook.

**Observed.** `EventSaved`, `WorkObserved` and `TimerObserved` have a `Headers` member. It is empty when there are no headers. Replies and state reads carry no headers over the wire. See [Observing what entities do](observing-what-entities-do.md).

## Workflows

A workflow is an entity underneath, so it carries headers the same way. `Start`, `Notify` and `Cancel` on a workflow ref carry what the propagators inject. The events that decide them are reported with those headers.

While the workflow is live, its work carries the headers of the command being handled. Each piece of work runs with them restored, so a `ctx.Send` from `Work` reaches the entity with them. The outcome of that work is decided with the same headers, so the next state's work carries them too. A fact that arrives while work is in flight is held. It is decided later, with the headers of the command that settles that work.

Nothing is added to the workflow's stored state. A workflow works out its work again from its state after a restart, and that work has no headers. The same holds for work that a timer starts: a workflow's wake is a library reminder, so `InjectForTimer` is never called for it. Headers go as far as the workflow lives, and no further.

An entity can send a recorded `Start` or `Signal` to a workflow. The workflow receives the headers of the issuing decision.

## Rolling out

Registering a propagator is what makes a node send the carrying message. Do it in two steps:

1. Deploy a version of Akka.Durable that understands headers to every node of the cluster.
2. Only then register a propagator, on any node.

A node that has an older version can not read the message. Its serializer fails with `Unknown generated serializer manifest [durable-carried-v1]`, so the command does not arrive and an `Ask` to that entity times out.

## Example

The propagator keeps the id in an `AsyncLocal`:

```csharp
public sealed class RequestIdPropagator : IHeaderPropagator
{
    public const string Key = "request-id";
    private static readonly AsyncLocal<string?> Current = new();

    public static string? RequestId
    {
        get => Current.Value;
        set => Current.Value = value;
    }

    public void Inject(IDictionary<string, string> headers)
    {
        if (Current.Value is { } id) headers[Key] = id;
    }

    public IDisposable Restore(IReadOnlyDictionary<string, string> headers)
    {
        var before = Current.Value;
        Current.Value = headers.GetValueOrDefault(Key);
        return new Undo(() => Current.Value = before);
    }

    private sealed class Undo(Action undo) : IDisposable
    {
        public void Dispose() => undo();
    }
}
```

An ASP.NET Core middleware sets it for each request, and one line registers the propagator:

```csharp
builder.Services.AddDurableHeaderPropagator<RequestIdPropagator>();

app.Use(async (context, next) =>
{
    RequestIdPropagator.RequestId = context.TraceIdentifier;
    await next();
});
```

An invoice can issue a typed `Ask` to a recipient entity. The recipient sees the same request ID. An observer reads it from `saved.Headers` for events from both entities. See [Observing what entities do](observing-what-entities-do.md#example-an-audit-trail).

The [audit trail sample](../samples/AuditTrail/README.md) uses a propagator to record who did each thing, and marks the events that a timer starts as done by the system.

---

Next: [Status and direction](status.md)
