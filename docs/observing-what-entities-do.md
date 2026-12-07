# Observing what entities do

Part of the [Akka.Durable guide](../README.md#guide).

An observer sees what entities do. It can count events, time work or write an audit trail. It reads only. The entity's decisions and service methods have no observer code.

Nothing is stored for an observer and nothing is sent over the wire. Observing adds no journal record, no serialized type and no field to a command.

## Built-in entity metrics

Subscribe to the `Akka.Durable` meter to collect these metrics. They are available as soon as a host starts an entity type. They work without an `IDurableObserver`.

| Instrument | Kind | Tags | What it measures |
| --- | --- | --- | --- |
| `akka.durable.entity.recovery.backoff` | Gauge | | Entity activations on this process waiting to retry recovery. |
| `akka.durable.entity.recovery.failures` | Counter | `entity.type` | Failed recovery attempts. |
| `akka.durable.entity.work.give_ups` | Counter | `entity.type`, `work.operation` | Work items settled as `GaveUp` after their retry policy runs out. |
| `akka.durable.entity.work.attempts_failed` | Counter | | Work attempts that fail or time out. |

The operation tag is the stored work name. The give-up counter increases after the settlement is saved. Skipped and expired work have their own stages. A continuation that asks to retry a successful delivery with `RetryLater` leaves the failed-attempt counter unchanged.

## Check entity recovery after a deploy

Register the recovery health check with your other host services.

```csharp
builder.Services.AddDurableEntityRecoveryHealthCheck();
```

The check is named `akka-durable-entity-recovery`. It is `Unhealthy` while any entity on this node waits to retry recovery. It reads the same entries as the recovery backoff gauge. When there are no entries, it is `Healthy`.

On failure, the check's `Data["entities"]` lists the `entityType`, `entityId` and `error` for each waiting entity. If a stored name cannot be resolved, the error includes that name. The check only reads this data. It never blocks host startup or stops an entity.

Wait a few minutes after the host starts. This gives reminders time to activate entities with pending work. Then require the check to be `Healthy` on each node before the deploy proceeds.

The blind spot is pending work whose wake row is missing. The check can see a recovery failure for that work only if something else activates the entity.

## What is reported

An observer implements `IDurableObserver`. It has three methods, and each has an empty default. Override the ones you need.

```csharp
public interface IDurableObserver
{
    void EventSaved(in EventSaved saved) { }
    void WorkMoved(in WorkObserved work) { }
    void TimerMoved(in TimerObserved timer) { }
}
```

**`EventSaved`.** One call for each event that `Decide` persisted, in journal order. It has the entity type and id, the journal sequence number, the event, the command whose decision wrote it, the time, and the [headers](headers-beside-a-command.md) of the decision, empty when there are none. It also has the cause of the decision (`EventCause`):

| Kind | What started the decision | `Id` |
| --- | --- | --- |
| `Command` | A command sent to the entity. | `null` |
| `Timer` | A timer that fired. | The timer's key. |
| `WorkAnswer` | A work continuation. | The work ID. |

The library's own records are not events. Work requests, attempts and settlements appear only through `WorkMoved`. A union event or command is shown as the case it holds.

**`WorkMoved`.** One call when recorded work moves to a new stage. It includes the request, the ID from `WorkDelivery`, the attempt number and the issuing decision's headers. The stages are `Issued`, `AttemptStarted`, `Acknowledged`, `GaveUp`, `Skipped`, `Expired` and `StillFailing`.

**`TimerMoved`.** One call when a timer is `Set` (with its due time), `Cancelled` or `Fired`. It has the timer's key. For `Set` and `Cancelled` it also has the `Headers` of the decision that set or cancelled the timer. For `Fired` it has the headers that a propagator added with `InjectForTimer`, which the decision the timer starts carries, or none. It never has the headers of the command that set the timer. A timer is reported only for the entity's own keys. The library's own reminders, whose keys start with `durable-`, are never reported. Observing writes nothing: a timer is still only a row in the reminder store.

Every observation has the entity type, the entity id and a time, `At`. The time comes from the entity's clock, the one that gives `DecisionContext.UtcNow`. The three types share the marker interface `IDurableObservation`.

## What is guaranteed

- **After the write.** An event is reported after the journal write that holds it has succeeded. Work is reported as issued when its write succeeds. Each attempt is reported when it starts.
- **Never on replay.** Nothing is reported while an entity recovers. A restarted entity does not report old events again.
- **On the entity's thread.** The call is made on the entity actor, one entity at a time. The entity waits for it. An observer must be quick. It must not block, and it must not call back into the entity. Hand slow work to another actor or a queue.
- **An observer can not fail the entity.** If an observer throws, the library logs one warning with the entity type and id, and carries on. The other observers are still called.
- **Order.** Several observers are all called, in the order they were registered.
- **No cost without observers.** The library checks for observers first. With none, it builds no observation, no cause and no work ID, and it does not convert a command. That check is the only work left.

One thing is not guaranteed. If the process stops between the journal write and the call, that observation is never made. After a restart the entity does not report it, because it does not report anything on replay. An observer is a live feed. For a complete record, read the journal.

The same instance serves every entity in the process, from many threads. Write an observer that is safe to call from many threads.

## Register an observer

Observers come from dependency injection. One line adds one:

```csharp
builder.Services.AddDurableObserver<MetricsObserver>();
```

An observer is a singleton. It works for sharded entities, for local hosting and for workflows. It needs nothing else in `WithDurableEntity`.

### Publish to the event stream

One line turns on a built-in observer that publishes every observation to the actor system's event stream:

```csharp
builder.Services.AddDurableEventStreamPublisher();
```

Subscribe once to `IDurableObservation` to get all three kinds:

```csharp
Context.System.EventStream.Subscribe(Self, typeof(IDurableObservation));
```

Nothing is published unless this line is there. The event stream is local to one node and lives in memory. An actor on another node does not receive these observations, and a subscriber that is not running misses them.

## Workflows

A workflow runs on the same actor as an entity, so it is reported the same way. Its events and the commands that decided them are the library's own types, and their contents may change between releases. Do not depend on them. The entity type is the workflow type's name and the id is the workflow's id.

A workflow reports its events. Its internal work and wake reminders do not produce work or timer observations. An entity that issues a typed `Start` or `Signal` produces work observations on the issuing entity.

## Example: telemetry

This observer counts events and times work with `System.Diagnostics.Metrics`:

```csharp
public sealed class MetricsObserver : IDurableObserver
{
    private static readonly Meter Meter = new("MyApp.Durable");
    private static readonly Counter<long> Events = Meter.CreateCounter<long>("durable.events");
    private static readonly Histogram<double> WorkSeconds = Meter.CreateHistogram<double>("durable.work.seconds");
    private readonly ConcurrentDictionary<string, DateTimeOffset> _issued = new();

    public void EventSaved(in EventSaved saved) =>
        Events.Add(1, new KeyValuePair<string, object?>("entity", saved.EntityType.Value));

    public void WorkMoved(in WorkObserved work)
    {
        if (work.Stage == WorkStage.Issued)
            _issued[work.Id] = work.At;
        else if (work.Stage is WorkStage.Acknowledged or WorkStage.GaveUp or WorkStage.Skipped or WorkStage.Expired && _issued.TryRemove(work.Id, out var at))
            WorkSeconds.Record((work.At - at).TotalSeconds,
                new KeyValuePair<string, object?>("entity", work.EntityType.Value));
    }
}
```

This includes time spent waiting between attempts. Work still open when the process stops has no duration in this observer.

## Example: an audit trail

This actor writes one row for each event. Business code does not change:

```csharp
public sealed class AuditActor : ReceiveActor
{
    public AuditActor(IAuditStore store)
    {
        Context.System.EventStream.Subscribe(Self, typeof(IDurableObservation));

        Receive<EventSaved>(saved => store.Add(new AuditRow(
            saved.EntityType.Value, saved.EntityId.Value, saved.SequenceNr, saved.Event.GetType().Name,
            saved.Cause.Kind.ToString(), saved.Cause.Id, saved.At,
            saved.Headers.GetValueOrDefault("request-id"))));
    }
}
```

Start it with `AddDurableEventStreamPublisher()` turned on, for example with `akka.WithActors((system, _, resolver) => system.ActorOf(resolver.Props<AuditActor>(), "audit"))`.

This gives you what happened, to which entity, and when. It also gives you whether a command, a timer or a continuation started it.

Use `WorkObserved` and `TimerObserved` to record work and timers.

Who asked is a header. A [header propagator](headers-beside-a-command.md) puts a request id beside each command, and the row above reads it from `saved.Headers`. Without a propagator, `Headers` is empty and the observation can not name the caller.

The trail is as reliable as the event stream: local to one node, and it misses what happens while the subscriber is down. If the trail must be complete, read the journal.

The [audit trail sample](../samples/AuditTrail/README.md) is a small web application that runs this example across two entities and a timer.

---

Next: [Headers beside a command](headers-beside-a-command.md)
