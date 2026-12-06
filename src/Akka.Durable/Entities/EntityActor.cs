using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using Akka.Actor;
using Akka.Cluster.Sharding;
using Akka.Event;
using Akka.Hosting;
using Akka.Persistence;
using Akka.Reminders;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable;

/// <summary>
/// Generic event-sourced host for an <see cref="EntityDefinition{TState,TCommand,TEvent}"/>.
/// Applications describe entities with Decide / Evolve; they do not subclass this actor.
/// </summary>
/// <remarks>
/// Runs unchanged under a local entity host or a Cluster.Sharding shard region.
/// </remarks>
internal sealed partial class EntityActor<TState, TCommand, TEvent> : ReceivePersistentActor
{
    /// <summary>
    /// Delay before rearming an overdue wake for work that is still in flight.
    /// </summary>
    internal static readonly TimeSpan WakeMargin = TimeSpan.FromSeconds(5);

    private readonly EntityId _entityId;
    private readonly EntityDefinition<TState, TCommand, TEvent> _definition;
    private readonly EntityOptions _options;
    private readonly IServiceProvider _services;
    private readonly ITimeProvider _timeProvider;
    private readonly ILoggingAdapter _log;

    // Cancelled when this incarnation stops. Recovery resumes work from the journal and ignores late outcomes.
    private readonly CancellationTokenSource _lifetime = new();

    // The handlers used by the workflow engine. Entities resolve typed calls from DI.
    private readonly EffectRoutes? _routes;

    // Recorded work that has not settled, by id. Kept by the persist handlers
    // and rebuilt in recovery from the journal records and the snapshot.
    private readonly SortedDictionary<long, PendingWork> _pending = [];

    // Who the continuation of pending work replies to: the sender of the command that issued it. Dead letters after a
    // restart. Kept in memory only.
    private readonly Dictionary<long, IActorRef> _origins = [];

    // When the next attempt of pending work is due, in this incarnation.
    private readonly Dictionary<long, DateTimeOffset> _retryAt = [];

    // True while this incarnation knows the wake reminder is stored. It is stored before the first write that leaves an
    // work pending, and removed once nothing is pending.
    private bool _wakeStored;

    // When the stored wake is due. A write that issues work with an earlier next attempt stores it again.
    private DateTimeOffset _wakeDue = DateTimeOffset.MaxValue;

    // Created lazily so entities that never touch reminders don't require them to be configured.
    private IReminderClient? _reminderClient;

    // The observers registered in DI, in registration order. Empty when there are none, which every call site checks first.
    private readonly IDurableObserver[] _observers;

    // The header propagators registered in DI, in registration order. None when there are none.
    private readonly HeaderPropagation _headerPropagation;

    private long _lastSnapshotSequenceNr;

    // Attempts in this incarnation whose outcomes have not arrived.
    private int _inFlight;

    // The host asked this entity to stop while an attempt was in flight. It stops at the end of the
    // first decision that leaves nothing in flight.
    private bool _stopRequested;

    // The watchers that subscribed to this entity's state. Each gets the state after every write that holds events.
    // Kept in memory only: never journaled or snapshotted. Created on the first subscribe, so an entity that nobody
    // watches allocates nothing.
    private HashSet<IActorRef>? _subscribers;

    public EntityActor(EntityId entityId, EntityDefinition<TState, TCommand, TEvent> definition,
        IServiceProvider services, ITimeProvider timeProvider)
    {
        _entityId = entityId;
        _definition = definition;
        _services = services;
        _timeProvider = timeProvider;
        _options = definition.Options ?? EntityOptions.Default;
        _routes = definition.AfterRecovery is null ? null : services.GetService<EffectRoutes>();
        _observers = [.. services.GetServices<IDurableObserver>()];
        _headerPropagation = services.GetService<HeaderPropagation>() ?? HeaderPropagation.None;

        _log = Context.GetLogger()
            .WithContext("EntityType", definition.TypeName.Value)
            .WithContext("EntityId", entityId.Value);

        PersistenceId = _options.PersistenceIdFactory(entityId, definition.TypeName);
        if (_options.JournalPluginId is not null) JournalPluginId = _options.JournalPluginId;
        if (_options.SnapshotPluginId is not null) SnapshotPluginId = _options.SnapshotPluginId;

        State = definition.InitialState(entityId);

        Recovers();
        Commands();
    }

    public override string PersistenceId { get; }

    public TState State { get; private set; }

    private EntityTypeName EntityType => _definition.TypeName;

    private IReminderClient Reminders
    {
        get
        {
            if (_reminderClient is not null)
                return _reminderClient;
            if (!ActorRegistry.For(Context.System).TryGet<ReminderSchedulerProxy>(out _))
                throw new InvalidOperationException($"Akka.Reminders is not configured for [{EntityType.Value}]. " +
                    "Configure WithLocalReminders or WithReminders on the host before issuing work or timers.");
            return _reminderClient = Context.ReminderClient().CreateClient(EntityType.Value, _entityId.Value);
        }
    }

    private DecisionContext<TState, TCommand, TEvent> NewContext() =>
        new(_entityId, EntityType, _timeProvider.Now) { Routes = _routes };

    #region Recovery

    private void Recovers()
    {
        Recover<SnapshotOffer>(offer =>
        {
            switch (offer.Snapshot)
            {
                case EntitySnapshot { State: TState state } snapshot:
                    State = state;
                    _pending.Clear();
                    foreach (var pending in snapshot.Pending.IsDefault ? [] : snapshot.Pending)
                        _pending[pending.Sequence] = pending;
                    break;

                case TState state:
                    State = state;
                    _pending.Clear();
                    break;

                default:
                    // Ignoring the snapshot is unsafe: Akka.Persistence resumes event replay AFTER the
                    // snapshot's sequence number, so every event the snapshot covered would be silently lost.
                    var found = offer.Snapshot is EntitySnapshot wrapped ? wrapped.State?.GetType() : offer.Snapshot?.GetType();
                    throw new EntityRecoveryException(
                        $"Entity [{PersistenceId}] cannot recover: snapshot at sequence number " +
                        $"[{offer.Metadata.SequenceNr}] holds a state of type [{found}] but the expected " +
                        $"state type is [{typeof(TState)}]. The snapshot cannot be skipped, because events it covers " +
                        "are not replayed. If the entity's events are still in the journal, delete the snapshot so " +
                        "the entity recovers from its events.");
            }

            _lastSnapshotSequenceNr = offer.Metadata.SequenceNr;
            _log.Debug("Recovered snapshot at SeqNr {0}", offer.Metadata.SequenceNr);
        });

        // The library's records rebuild pending work. Registered before TEvent, so they never reach Evolve.
        // Akka.Persistence sets LastSequenceNr to an entry's number before its handler runs: it identifies the work request.
        Recover<IStoredWork>(work => Track(work, LastSequenceNr));
        Recover<WorkAttemptStarted>(Track);
        Recover<WorkSettled>(settled => _pending.Remove(settled.Id));

        // Replay only domain events through Evolve. Decide is not used to replay events.
        // A C# 15 union TEvent comes back from the journal as the union, because WithDurableEntity requires
        // it to have its own serializer (a union marked [AkkaSerializable(Manifest = ...)]).
        Recover<TEvent>(Apply);

        Recover<RecoveryCompleted>(_ =>
        {
            _log.Debug("Recovery completed at SeqNr {0}", LastSequenceNr);
            ContinuePendingWork();
        });

        // Catch-all, registered last (handlers match in registration order). An unmatched journal entry
        // is otherwise skipped silently by Akka.Persistence, leaving the entity with missing state.
        Recover<object>(HandleUnrecognizedJournalEntry);
    }

    private void HandleUnrecognizedJournalEntry(object entry)
    {
        var problem =
            $"Entity [{PersistenceId}] journal entry at sequence number [{LastSequenceNr}] is of type " +
            $"[{entry.GetType()}] but the expected event type is [{typeof(TEvent)}].";

        if (_options.SkipUnrecognizedJournalEntries)
        {
            // Opted in: keep the entity available, but never quietly.
            _log.Error("{0} Skipping it because EntityOptions.SkipUnrecognizedJournalEntries is enabled.", problem);
            return;
        }

        throw new EntityRecoveryException(
            $"{problem} Recovery stops rather than continue with missing state. To repair or drop such " +
            "entries, bind an IReadEventAdapter to the journal; to skip them, enable " +
            "EntityOptions.SkipUnrecognizedJournalEntries.");
    }

    private void Apply(TEvent @event) => State = _definition.Evolve(State, @event);

    private void ContinuePendingWork()
    {
        if (_pending.Count > 0)
            _wakeStored = true;

        var exhausted = new List<PendingWork>();
        foreach (var pending in _pending.Values)
        {
            Validate(pending.Work, recovering: true);
            var policy = pending.Work.Options.Policy;
            if (policy.Allows(pending.Attempt + 1))
                _retryAt[pending.Sequence] = RetryWakeAt(pending.Work, NextAttemptAt(pending.StartedAt, policy, pending.Attempt));
            else
                exhausted.Add(pending);
        }

        GiveUpAfterRecovery(exhausted, 0);
    }

    private void GiveUpAfterRecovery(List<PendingWork> exhausted, int index)
    {
        if (index == exhausted.Count)
        {
            AfterRecovery();
            return;
        }

        var pending = exhausted[index];
        FinishWork(pending, pending.Work, WorkStage.GaveUp, answer: null, Context.System.DeadLetters,
            then: () => GiveUpAfterRecovery(exhausted, index + 1));
    }

    /// <summary>
    /// Rearm the wake for pending work. A workflow can also act on its recovered state.
    /// </summary>
    private void AfterRecovery()
    {
        if (_pending.Count > 0)
            DeferStashing(async () =>
            {
                await TryStoreWakeAsync();
                RunAfterRecovery();
            });
        else
            RunAfterRecovery();
    }

    private void RunAfterRecovery()
    {
        if (_definition.AfterRecovery is null) return;

        var pending = _definition.AfterRecovery(State, NewContext());
        if (pending.Effects.IsDefaultOrEmpty && pending.Events.IsDefaultOrEmpty) return;

        // The asker of the request that started this work belongs to the previous incarnation.
        Commit(pending, Context.System.DeadLetters, reminder: null, Trigger.AfterRecovery);
    }

    #endregion

    #region Command processing

    private void Commands()
    {
        // Must precede Command<TCommand> so reminder envelopes are never treated as commands.
        Command<ReminderEnvelope>(HandleReminder);

        // State query, handled outside TCommand so Decide never sees it. Akka.Persistence stashes
        // incoming messages until the current decision completes. A work result can arrive after the read.
        // Must precede Command<TCommand> for the same reason as ReminderEnvelope.
        Command<GetEntityState>(_ => Sender.Tell(new EntityStateReply(State!, LastSequenceNr)));

        // A state subscription. Registering and the first snapshot are one message, so no write falls between them.
        // Stashed like the read, so the first snapshot is the state the read would return.
        Command<SubscribeToState>(_ => Subscribe(Sender));
        Command<Terminated>(terminated => _subscribers?.Remove(terminated.ActorRef));

        Command<GetPendingWork>(_ => Sender.Tell(new PendingWorkReply([.. _pending.Values
            .Select(pending => pending.Work)
            .GroupBy(work => (work.Operation, Then: work.Options.Then?.Name, GaveUp: work.Options.GaveUp?.Name, Guard: work.Options.Guard?.Name))
            .Select(group => new PendingWorkGroup(group.Key.Operation, group.Count(), group.Key.Then, group.Key.GaveUp, group.Key.Guard))])));

        // Before Command<TCommand>: a command that travels with headers is unwrapped here.
        Command<Carried>(carried => HandleForeign(carried.Command, Sender, carried.Headers));
        Command<RunEntityAsk>(asked => HandleWorkflowAsk(asked, Sender, headers: null));

        Command<TCommand>(command => HandleCommand(command, Sender, reminder: null, headers: null));
        Command<EffectCompleted>(HandleEffectCompleted);
        Command<RetryDue>(HandleRetryDue);
        Command<ContinueWork>(continuation =>
        {
            if (_pending.TryGetValue(continuation.Sequence, out var pending) &&
                pending.Attempt == continuation.Attempt)
                FinishWork(pending, pending.Work, continuation.Stage, continuation.Answer, OriginOf(pending.Sequence));
        });
        Command<StopEntity>(_ => RequestStop());

        Command<SaveSnapshotSuccess>(HandleSnapshotSaved);
        Command<SaveSnapshotFailure>(f =>
            _log.Warning(f.Cause, "Failed to save snapshot at SeqNr {0}", f.Metadata.SequenceNr));
        Command<DeleteSnapshotsSuccess>(_ => { });
        Command<DeleteSnapshotsFailure>(f =>
            _log.Warning(f.Cause, "Failed to delete snapshots matching {0}", f.Criteria));
        Command<DeleteMessagesSuccess>(_ => { });
        Command<DeleteMessagesFailure>(f =>
            _log.Warning(f.Cause, "Failed to delete events up to SeqNr {0}", f.ToSequenceNr));

        // Last: a message of any other type is a command only if the definition says how (Accepts).
        Command<object>(message => HandleForeign(message, Sender, headers: null));
    }

    private void HandleCommand(TCommand command, IActorRef origin, ReminderEnvelope? reminder,
        ImmutableDictionary<string, string>? headers, string? deliveryId = null)
    {
        var decision = _definition.Decide(State, command, NewContext() with { DeliveryId = deliveryId });

        // A stashed timer comes back through HandleReminder when the stash is released, so it fires once: when decided.
        if (reminder is not null && decision is not Stashed) headers = FireTimer(reminder.Key.Name);

        var trigger = reminder is not null ? Trigger.FromTimer(reminder.Key.Name, command, headers)
            : Trigger.FromCommand(command, headers);

        switch (decision)
        {
            case Handled<TCommand, TEvent> handled:
                Commit(handled, origin, reminder, trigger);
                break;

            case Ignored:
                // Deliberately ignored reminders are acknowledged so they aren't redelivered.
                if (reminder is not null) AckReminder(reminder);
                StopIfRequested();
                break;

            case NotHandled:
                // Policy: an unhandled reminder is NACKed (scheduler retry policy applies)
                // rather than silently acknowledged.
                if (reminder is not null)
                {
                    NackReminder(reminder, "Entity decider returned NotHandled for reminder payload");
                    Unhandled(reminder);
                }
                else
                {
                    Unhandled(command);
                }
                StopIfRequested();
                break;

            case Stashed:
                // Stashes the original envelope + sender. A stashed reminder is not
                // acknowledged until it is actually processed after UnstashAll.
                Stash.Stash();
                StopIfRequested();
                break;

            default:
                throw new InvalidOperationException(
                    $"{EntityType.Value}.Decide returned an uninitialized Decision for command {command}.");
        }
    }

    private void HandleReminder(ReminderEnvelope envelope)
    {
        if (envelope.Message is WorkWake)
        {
            HandleWake(envelope);
            return;
        }

        // Handled.Schedule only accepts TCommand, so the payload was a TCommand when it was scheduled.
        // The check still guards against a payload that changed type in reminder storage.
        if (envelope.Message is TCommand command)
        {
            HandleCommand(command, Sender, envelope, headers: null);
            return;
        }

        _log.Warning("Reminder {0} payload of type {1} is not a {2}",
            envelope.Key, envelope.Message?.GetType(), typeof(TCommand));
        NackReminder(envelope, $"Reminder payload is not a {typeof(TCommand).Name}");
        Unhandled(envelope);
    }

    /// <summary>Unwraps a carried command or adapts a message accepted by this definition.</summary>
    /// <param name="headers">The headers of the carried command, otherwise null.</param>
    private void HandleForeign(object message, IActorRef origin, ImmutableDictionary<string, string>? headers)
    {
        if (message is RunEntityAsk asked)
        {
            HandleWorkflowAsk(asked, origin, headers);
            return;
        }
        if (message is TCommand command)
        {
            HandleCommand(command, origin, reminder: null, headers);
            return;
        }

        if (_definition.TryAccept(message, out var accepted))
        {
            HandleCommand(accepted, origin, reminder: null, headers);
            return;
        }

        // The sender gets no reply. Akka.NET reports an unhandled message at info level at most, and only
        // the first few of them, so say here what was refused and how to accept it.
        var type = message.GetType().Name;
        _log.Warning(
            "[{0}/{1}] received a message of type {2}, which its definition does not accept. " +
            "Declare the type with Accepts<{2}>, or send one of its commands.",
            EntityType.Value, _entityId.Value, type);
        Unhandled(message);
    }

    private void HandleWorkflowAsk(RunEntityAsk asked, IActorRef origin, ImmutableDictionary<string, string>? headers)
    {
        if (asked.Command is TCommand command && command is not IUnion { Value: null })
            HandleCommand(command, origin, reminder: null, headers, asked.DeliveryId);
        else
            origin.Tell(new Status.Failure(new ArgumentException($"Workflow ask to {PersistenceId} requires a valid {typeof(TCommand)} command.")));
    }

    /// <summary>Handles an attempt outcome from typed work or the workflow engine.</summary>
    private void HandleEffectCompleted(EffectCompleted completed)
    {
        // An outcome sent just before a restart can reach the next incarnation, which never counted it.
        if (completed.Incarnation != _lifetime.Token)
            return;
        _inFlight = Math.Max(0, _inFlight - 1);

        if (completed.Sequence > 0)
        {
            SettleAttempt(completed);
            return;
        }

        var outcome = completed.Outcome;
        if (completed.Failure is { } failure)
        {
            if (completed.Failed is null)
            {
                // Nothing tells the entity about the failure: it is logged and dropped.
                LogFailedEffect(completed.Effect, failure, "State is unchanged.");
                StopIfRequested();
                return;
            }

            // The effect says what a failure means to this entity: it is an outcome like any other.
            LogFailedEffect(completed.Effect, failure, "The entity decides on the failure.");
            outcome = completed.Failed(failure);
        }

        switch (outcome)
        {
            case TCommand command:
                HandleCommand(command, completed.Origin, reminder: null, completed.Headers);
                break;

            case null:
                _log.Debug("Effect {0} completed with no outcome", completed.Effect.GetType().Name);
                StopIfRequested();
                break;

            default:
                throw new InvalidOperationException(
                    $"The handler for effect {completed.Effect.GetType().Name} returned a {outcome.GetType()}, which is " +
                    $"not a {typeof(TCommand)}. A handler returns one of the entity's commands.");
        }
    }

    private void SettleAttempt(EffectCompleted completed)
    {
        if (!_pending.TryGetValue(completed.Sequence, out var pending) || pending.Attempt != completed.Attempt)
        {
            StopIfRequested();
            return;
        }

        var origin = OriginOf(completed.Sequence);
        if (completed.Failure is { } failure)
            RetryWork(pending, pending.Work, origin, failure);
        else if (completed.Outcome is WorkflowOutcomePending)
            RetryWork(pending, pending.Work, origin, failure: null, awaitingOutcome: true);
        else
            FinishWork(pending, pending.Work, WorkStage.Acknowledged, completed.Outcome, origin);
    }

    private void LogFailedEffect(object effect, Exception failure, string consequence)
    {
        if (failure is MissingEffectHandlerException missing)
            LogMissingHandler(missing);
        else
            _log.Warning(failure, "Effect {0} failed for entity [{1}/{2}]. {3}",
                effect.GetType().Name, EntityType.Value, _entityId.Value, consequence);
    }

    // The effect's contents may hold personal data, so only its type is named.
    private void LogMissingHandler(MissingEffectHandlerException missing) =>
        _log.Error("No effect handler is registered for effect {0} issued by [{1}/{2}]. Register it at startup with " +
                   "services.{3}. The effect was not run.",
            missing.EffectType, EntityType.Value, _entityId.Value, missing.HandlerInterface);

    /// <summary>
    /// Journals a decision and then runs its effects. The decision's events, <paramref name="records"/> and one
    /// <see cref="IStoredWork"/> for each work item go in one <c>PersistAll</c>, which is one atomic
    /// write: all of them are stored, or none.
    /// </summary>
    /// <remarks>
    /// When the write leaves work pending and the wake is not stored yet, the wake is stored first. If that fails,
    /// nothing is written, the command fails, and the decision's other effects do not run.
    /// </remarks>
    /// <param name="handled">The decision.</param>
    /// <param name="origin">Who <c>Reply</c> answers.</param>
    /// <param name="reminder">The reminder delivery that carried the command, acknowledged once it is decided.</param>
    /// <param name="trigger">What started the decision and which command it decided, for the observers.</param>
    /// <param name="records">Library records that settle work or start an attempt.</param>
    /// <param name="then">Runs last, after the effects. Used to decide the next give-up after recovery.</param>
    private void Commit(
        Handled<TCommand, TEvent> handled, IActorRef origin, ReminderEnvelope? reminder, Trigger trigger,
        ImmutableArray<object> records = default, Action? then = null)
    {
        if (handled.RetryRequested)
            throw new InvalidOperationException("Use ctx.RetryLater() only in a work answer continuation.");

        ImmutableArray<TEvent> events = handled.Events.IsDefault ? [] : handled.Events;
        ImmutableArray<EntityEffect> effects = handled.Effects.IsDefault ? [] : handled.Effects;

        var now = _timeProvider.Now;
        var issued = new List<IssuedWork>();
        foreach (var effect in effects)
            if (effect is WorkEffect work)
            {
                try
                {
                    issued.Add(new IssuedWork(Issue(work.Work, now, trigger.Headers)));
                }
                catch (InvalidOperationException error)
                {
                    _log.Error(error, "Could not issue work for entity {0}.", PersistenceId);
                    if (!origin.IsNobody() && !origin.Equals(Context.System.DeadLetters))
                        origin.Tell(new Status.Failure(error), Self);
                    if (reminder is not null)
                        NackReminder(reminder, error.Message);
                    StopIfRequested();
                    return;
                }
            }

        var earliestIssued = issued.Select(item => NextAttemptAt(now, item.Record.Options.Policy, 1))
            .DefaultIfEmpty(DateTimeOffset.MaxValue).Min();
        if (earliestIssued != DateTimeOffset.MaxValue && (!_wakeStored || earliestIssued < _wakeDue))
        {
            // The wake is stored before the write, so no crash can leave work with nothing to wake the entity.
            // Inside a stashing defer, so no other command is decided in between.
            var others = NextWake();
            var due = earliestIssued < others ? earliestIssued : others;
            DeferStashing(async () =>
            {
                try
                {
                    await StoreWakeAsync(due);
                }
                catch (Exception error)
                {
                    _log.Error(error, "Entity [{0}/{1}] could not store the reminder that wakes it after a crash, so " +
                                      "the decision that issues work is not journaled and the command fails.",
                        EntityType.Value, _entityId.Value);
                    if (!origin.IsNobody() && !origin.Equals(Context.System.DeadLetters))
                        origin.Tell(new Status.Failure(error), Self);
                    if (reminder is not null) NackReminder(reminder, "The wake reminder could not be stored");
                    StopIfRequested();
                    then?.Invoke();
                    return;
                }

                Write(events, effects, issued, records, origin, reminder, then, trigger);
            });
            return;
        }

        Write(events, effects, issued, records, origin, reminder, then, trigger);
    }

    private void Write(
        ImmutableArray<TEvent> events, ImmutableArray<EntityEffect> effects, List<IssuedWork> issued,
        ImmutableArray<object> records, IActorRef origin, ReminderEnvelope? reminder, Action? then,
        Trigger trigger)
    {
        var batch = ImmutableArray.CreateBuilder<object>(events.Length + (records.IsDefault ? 0 : records.Length) + issued.Count);
        foreach (var @event in events) batch.Add(@event!);
        if (!records.IsDefault) batch.AddRange(records);
        foreach (var item in issued) batch.Add(item.Record);

        // Match work to journal sequence numbers in write order.
        var next = 0;

        // True once one of the decision's events is journaled and applied. Only then do the subscribers get a snapshot.
        var applied = false;

        // An empty batch is fine here: PersistAll routes onCompleteAsync through the internal
        // *stashing* Defer, so no further commands are processed until the effects are dispatched.
        // (Public DeferAsync does NOT stash - don't swap it in.)
        PersistAll(batch.ToImmutable(), entry =>
        {
            switch (entry)
            {
                case IStoredWork work:
                    var workSequence = LastSequenceNr;
                    issued[next++].Sequence = workSequence;
                    Track(work, workSequence);
                    _origins[workSequence] = origin;
                    ObserveWork(workSequence, work, WorkStage.Issued, 0);
                    break;
                case WorkAttemptStarted attempt:
                    Track(attempt);
                    break;
                case WorkSettled settled:
                    if (_pending.Remove(settled.Id, out var finished))
                    {
                        Forget(settled.Id);
                        _workAlerts.Remove(settled.Id);
                        ObserveWork(settled.Id, finished.Work, (WorkStage)settled.Stage, finished.Attempt);
                    }
                    break;
                default:
                    Apply((TEvent)entry);
                    applied = true;
                    ObserveEvent(entry, trigger);
                    break;
            }
        }, onCompleteAsync: async () =>
        {
            if (batch.Count > 0) MaybeSnapshot();
            var failure = await DispatchAsync(effects, origin, issued, trigger.Headers);

            // A subscriber sees the state a read could return once this decision completes.
            if (applied) Publish();

            if (failure is not null)
            {
                _log.Error(failure, "Could not store a timer change for entity {0}.", PersistenceId);
                if (reminder is not null)
                    NackReminder(reminder, failure.Message);
                else if (!origin.IsNobody() && !origin.Equals(Context.System.DeadLetters))
                    origin.Tell(new Status.Failure(failure), Self);
            }
            else if (reminder is not null)
            {
                AckReminder(reminder);
            }

            // Nothing is pending any more: the wake is not needed. Removed best effort, before the next command, so
            // new work stores it again.
            if (_pending.Count == 0 && _wakeStored) await RemoveWakeAsync();

            StopIfRequested();
            then?.Invoke();
        });
    }

    private DateTimeOffset NextAttemptAt(DateTimeOffset start, RetryPolicy policy, int attempt) =>
        start + _options.WorkTimeout + policy.WaitAfter(attempt);

    /// <summary>
    /// The host asks the entity to stop. It buffers messages until the entity finishes its in-flight attempts.
    /// </summary>
    /// <remarks>
    /// <para>Rearm the wake for pending work before stopping.</para>
    /// <para>The wait is bounded during a rebalance or a node shutdown: the shard stops the entity itself once its
    /// hand-off timeout has passed.</para>
    /// </remarks>
    private void RequestStop()
    {
        _stopRequested = true;
        if (_inFlight > 0)
            _log.Debug("Stop deferred until {0} work attempts in flight have completed", _inFlight);

        if (_pending.Count == 0 || _retryWakeWriteFailed)
        {
            StopIfRequested();
            return;
        }

        DeferStashing(async () =>
        {
            await TryStoreWakeAsync();
            StopIfRequested();
        });
    }

    /// <summary>Stops the entity if its host asked it to and no attempt is in flight.</summary>
    private void StopIfRequested()
    {
        if (_stopRequested && _inFlight == 0) Context.Stop(Self);
    }

    /// <summary>
    /// Runs <paramref name="action"/> after everything persisted so far, with commands stashed until it has finished.
    /// It may persist again.
    /// </summary>
    private void DeferStashing(Func<Task> action) =>
        PersistAll(Array.Empty<object>(), _ => { }, onCompleteAsync: action);

    #endregion

    private IActorRef OriginOf(long sequence) =>
        _origins.TryGetValue(sequence, out var origin) ? origin : Context.System.DeadLetters;

    private void Forget(long sequence)
    {
        _origins.Remove(sequence);
        _retryAt.Remove(sequence);
    }

    private void HandleRetryDue(RetryDue due)
    {
        if (!_pending.TryGetValue(due.Sequence, out var pending) || pending.Attempt != due.Attempt - 1 ||
            !_retryAt.Remove(due.Sequence))
            return;

        var origin = OriginOf(due.Sequence);
        var attempt = new WorkAttemptStarted(due.Sequence, due.Attempt, _timeProvider.Now);
        Commit(Decisions.None<TCommand, TEvent>(), origin, reminder: null, Trigger.None, [attempt],
            then: () => StartAttempt(due.Sequence, origin));
    }

    private void StartAttempt(long sequence, IActorRef origin)
    {
        if (_pending.TryGetValue(sequence, out var pending))
            StartWork(pending, pending.Work, origin);
    }

    #region The wake

    /// <summary>
    /// Rearm the wake before acknowledging it and starting eligible attempts. The acknowledgement leaves the newer
    /// reminder with the same key in place.
    /// </summary>
    private void HandleWake(ReminderEnvelope envelope)
    {
        _wakeStored = false;
        _wakeDue = DateTimeOffset.MaxValue;
        DeferStashing(async () =>
        {
            var now = _timeProvider.Now;
            if (envelope.Message is WorkWake { At: { } at } && at > now) now = at;
            var ready = _retryAt.Where(retry => retry.Value <= now)
                .Select(retry => new RetryDue(retry.Key, _pending[retry.Key].Attempt + 1)).ToArray();
            if (_pending.Count > 0)
            {
                try
                {
                    await StoreWakeAsync(NextWakeAfterDelivery(now));
                }
                catch (Exception error) when (!_lifetime.IsCancellationRequested)
                {
                    _log.Error(error, "Could not store the work wake reminder for {0}.", PersistenceId);
                    NackReminder(envelope, error.Message);
                    return;
                }
            }
            AckReminder(envelope);
            foreach (var retry in ready)
                Self.Tell(retry, Self);
            StopIfRequested();
        });
    }

    private DateTimeOffset NextWake()
    {
        var earliest = DateTimeOffset.MaxValue;
        foreach (var pending in _pending.Values)
        {
            var due = _retryAt.TryGetValue(pending.Sequence, out var at)
                ? at : NextAttemptAt(pending.StartedAt, pending.Work.Options.Policy, pending.Attempt);
            if (due < earliest) earliest = due;
        }

        var now = _timeProvider.Now;
        return earliest > now ? earliest : now;
    }

    private DateTimeOffset NextWakeAfterDelivery(DateTimeOffset now)
    {
        var earliest = DateTimeOffset.MaxValue;
        foreach (var pending in _pending.Values)
        {
            var policy = pending.Work.Options.Policy;
            var due = _retryAt.TryGetValue(pending.Sequence, out var at)
                ? at > now ? at : NextAttemptAt(now, policy, pending.Attempt + 1)
                : NextAttemptAt(pending.StartedAt, policy, pending.Attempt);
            if (due <= now)
                due = now + WakeMargin;
            if (due < earliest)
                earliest = due;
        }
        return earliest;
    }

    private async Task StoreWakeAsync(DateTimeOffset due)
    {
        EnsureScheduled(await Reminders.ScheduleSingleReminderAsync(
            new ReminderKey(WorkWake.Key), due, new WorkWake(due), ct: _lifetime.Token));
        _wakeStored = true;
        _wakeDue = due;
    }

    /// <summary>Rearms pending work during recovery or shutdown, when there is no caller to notify.</summary>
    private async Task TryStoreWakeAsync()
    {
        try
        {
            await StoreWakeAsync(NextWake());
        }
        catch (Exception error) when (!_lifetime.IsCancellationRequested)
        {
            _log.Error(error, "Entity [{0}/{1}] could not store the reminder that wakes it for its {2} pending work items.",
                EntityType.Value, _entityId.Value, _pending.Count);
        }
    }

    private async Task RemoveWakeAsync()
    {
        _wakeStored = false;
        _wakeDue = DateTimeOffset.MaxValue;
        try
        {
            var cancelled = await Reminders.CancelReminderAsync(new ReminderKey(WorkWake.Key), _lifetime.Token);
            if (cancelled.ResponseCode is not (ReminderCancelResponseCode.Success or ReminderCancelResponseCode.NotFound))
                _log.Warning("Failed to remove the wake of entity [{0}/{1}]: {2} {3}. A wake that fires with nothing " +
                             "pending does nothing.", EntityType.Value, _entityId.Value, cancelled.ResponseCode, cancelled.Message);
        }
        catch (Exception error) when (!_lifetime.IsCancellationRequested)
        {
            _log.Warning(error, "Failed to remove the wake of entity [{0}/{1}]. A wake that fires with nothing pending " +
                                "does nothing.", EntityType.Value, _entityId.Value);
        }
    }

    #endregion

    #region Effects

    /// <param name="effects">The decision's effects, in order.</param>
    /// <param name="origin">Who <c>Reply</c> answers.</param>
    /// <param name="issued">The decision's recorded work, in order, with its journal sequence numbers.</param>
    /// <param name="headers">The headers of the command that was decided, or null.</param>
    private async Task<Exception?> DispatchAsync(
        ImmutableArray<EntityEffect> effects, IActorRef origin, IReadOnlyList<IssuedWork> issued,
        ImmutableDictionary<string, string>? headers)
    {
        var recorded = 0;
        foreach (var effect in effects)
        {
            switch (effect)
            {
                case WorkEffect:
                    StartAttempt(issued[recorded++].Sequence, origin);
                    break;

                case ReplyEffect reply:
                    origin.Tell(reply.Response, Self);
                    break;

                case WorkflowExecute execute:
                    // A workflow's own work. Started, not awaited: the outcome returns as an EffectCompleted message.
                    await StartExecuteAsync(execute, origin, headers);
                    break;

                case WorkflowLog log:
                    // Awaited in place; later effects and commands wait. Keep this await on the actor
                    // scheduler so the rest of the decision stays inside the actor.
                    var outcome = await InvokeAsync(_services.CreateAsyncScope(),
                        async (services, ct) =>
                        {
                            await log.Write(services, ct);
                            return null;
                        }, timeout: null, headers);
                    _lifetime.Token.ThrowIfCancellationRequested();
                    if (outcome.Failure is { } failure)
                        _log.Warning(failure, "Workflow logging failed for entity [{0}/{1}]. Continuing with the next effect.",
                            EntityType.Value, _entityId.Value);
                    break;

                case ScheduleEffect:
                case ScheduleRecurringEffect:
                case CancelTimerEffect:
                    try
                    {
                        await ChangeTimerAsync(effect, headers);
                    }
                    catch (Exception error) when (_definition.AfterRecovery is null && !_lifetime.IsCancellationRequested)
                    {
                        return error;
                    }
                    break;

                case UnstashAllEffect:
                    Stash.UnstashAll();
                    break;

                case StopEffect:
                    Passivate();
                    return null; // Handled.Add guarantees Stop is the last effect

                default:
                    throw new InvalidOperationException($"Unsupported entity effect: {effect.Value}");
            }
        }
        return null;
    }

    private async Task ChangeTimerAsync(EntityEffect effect, ImmutableDictionary<string, string>? headers)
    {
        switch (effect)
        {
            case ScheduleEffect schedule:
                var now = _timeProvider.Now;
                var due = now + schedule.Delay;
                EnsureScheduled(await Reminders.ScheduleSingleReminderAsync(
                    new ReminderKey(schedule.Key),
                    due,
                    schedule.Message,
                    ct: _lifetime.Token));
                ObserveTimer(schedule.Key, TimerStage.Set, due, now, headers);
                break;

            case ScheduleRecurringEffect recurring:
                var started = _timeProvider.Now;
                var firstDue = started + recurring.InitialDelay;
                EnsureScheduled(await Reminders.ScheduleRecurringReminderAsync(
                    new ReminderKey(recurring.Key),
                    firstDue,
                    recurring.Interval,
                    recurring.Message,
                    ct: _lifetime.Token));
                ObserveTimer(recurring.Key, TimerStage.Set, firstDue, started, headers);
                break;

            case CancelTimerEffect cancel:
                var cancelled = await Reminders.CancelReminderAsync(
                    new ReminderKey(cancel.Key), _lifetime.Token);
                // Cancelling a reminder that doesn't exist is not an error.
                if (cancelled.ResponseCode is ReminderCancelResponseCode.Success)
                    ObserveTimer(cancel.Key, TimerStage.Cancelled, due: null, _timeProvider.Now, headers);
                if (cancelled.ResponseCode is not (ReminderCancelResponseCode.Success
                    or ReminderCancelResponseCode.NotFound))
                {
                    if (!cancel.BestEffort)
                        throw new InvalidOperationException(
                            $"Failed to cancel reminder [{cancel.Key}]: {cancelled.ResponseCode} {cancelled.Message}");

                    _log.Warning("Failed to cancel reminder [{0}] for entity [{1}/{2}]: {3} {4}. Continuing.",
                        cancel.Key, EntityType.Value, _entityId.Value, cancelled.ResponseCode, cancelled.Message);
                }

                break;
        }
    }

    private async Task StartExecuteAsync(WorkflowExecute execute, IActorRef origin, ImmutableDictionary<string, string>? headers)
    {
        if (execute.Resolve is null)
            throw new InvalidOperationException("Workflow work requires a handler factory.");

        var scope = _services.CreateAsyncScope();
        Func<CancellationToken, Task<object?>> invoke;
        try
        {
            // A missing or ambiguous handler is a configuration error and goes to supervision.
            // Only the handler's own run is best effort.
            invoke = execute.Resolve(scope.ServiceProvider);
        }
        catch (Exception ex)
        {
            if (ex is MissingEffectHandlerException missing)
                LogMissingHandler(missing);
            await scope.DisposeAsync();
            throw;
        }

        StartHandler(scope, invoke, execute.Effect, origin, execute.Failed, sequence: 0, attempt: 0, headers);
    }

    /// <summary>
    /// Starts a handler and does not wait for it: its outcome comes back as an <see cref="EffectCompleted"/>.
    /// </summary>
    /// <param name="sequence">The journal sequence of the stored request, or 0 for workflow work.</param>
    /// <param name="attempt">The attempt of recorded work, or 0 for workflow work.</param>
    /// <param name="headers">The headers the handler runs with.</param>
    private void StartHandler(
        AsyncServiceScope scope, Func<CancellationToken, Task<object?>> invoke, object effect, IActorRef origin,
        Func<Exception, object?>? failed, long sequence, int attempt, ImmutableDictionary<string, string>? headers)
    {
        var self = Self;
        var lifetime = _lifetime.Token;
        var log = _log;
        _inFlight++;
        _ = InvokeAsync(scope, (_, ct) => invoke(ct), timeout: null, headers).ContinueWith(t =>
        {
            // This incarnation is gone. Its successor recovers the pending work.
            if (lifetime.IsCancellationRequested) return;

            if (t.IsCompletedSuccessfully)
            {
                self.Tell(new EffectCompleted(lifetime, effect, t.Result.Result, t.Result.Failure, origin, failed, headers, sequence, attempt), self);
            }
            else
            {
                log.Error(t.Exception, "The outcome of effect {0} could not be observed", effect.GetType().Name);
                // Retire the in-flight attempt. Recorded work counts this as a failure.
                self.Tell(new EffectCompleted(lifetime, effect, null, sequence > 0 ? t.Exception : null, origin, null, headers, sequence, attempt), self);
            }
        }, TaskScheduler.Default);
    }

    private readonly record struct EffectOutcome(object? Result, Exception? Failure);

    /// <summary>
    /// Runs one piece of service work inside <paramref name="scope"/> under a time budget. Never throws for the
    /// work's own failure or timeout; those come back in the outcome. Disposes the scope once the work has
    /// really finished, which can be after a timeout.
    /// </summary>
    /// <param name="headers">The headers the propagators restore inside the task that runs the work, or null.</param>
    private async Task<EffectOutcome> InvokeAsync(
        AsyncServiceScope scope,
        Func<IServiceProvider, CancellationToken, Task<object?>> invoke,
        TimeSpan? timeout,
        ImmutableDictionary<string, string>? headers)
    {
        var limit = timeout ?? _options.WorkTimeout;
        var cts = CancellationTokenSource.CreateLinkedTokenSource(_lifetime.Token);
        cts.CancelAfter(limit);

        Task<object?> task;
        try
        {
            // Service awaits must remain able to finish after this actor stops. Task.Run keeps
            // them off the actor synchronization context; only interpreting the result returns to it.
            task = Task.Run(() =>
            {
                cts.Token.ThrowIfCancellationRequested();
                return headers is null
                    ? invoke(scope.ServiceProvider, cts.Token)
                    : InvokeRestoredAsync(scope.ServiceProvider, invoke, headers, cts.Token);
            });
        }
        catch
        {
            cts.Dispose();
            await scope.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        try
        {
            return new EffectOutcome(await task.WaitAsync(limit, _lifetime.Token).ConfigureAwait(false), null);
        }
        catch (Exception ex) when (!_lifetime.IsCancellationRequested)
        {
            // Either WaitAsync gave up first, or our CancelAfter fired and the task honoured it.
            var timedOut = (ex is TimeoutException && !task.IsCompleted) || cts.IsCancellationRequested;
            var failure = timedOut
                ? new TimeoutException($"Effect did not complete within {limit}.", ex)
                : ex;

            return new EffectOutcome(null, failure);
        }
        finally
        {
            // A timed-out task may still be using scoped services; never dispose
            // its scope underneath it. Release once it actually finishes.
            if (task.IsCompleted)
            {
                cts.Dispose();
                await scope.DisposeAsync().ConfigureAwait(false);
            }
            else
            {
                ReleaseWhenComplete(task, scope, cts, _log);
            }
        }
    }

    /// <summary>Restores the headers, runs the work, and undoes the restore. Async, so what is set stays in this call.</summary>
    private async Task<object?> InvokeRestoredAsync(
        IServiceProvider services,
        Func<IServiceProvider, CancellationToken, Task<object?>> invoke,
        ImmutableDictionary<string, string> headers,
        CancellationToken cancellationToken)
    {
        using var restored = _headerPropagation.Restore(headers, _log);
        return await invoke(services, cancellationToken).ConfigureAwait(false);
    }

    private static void ReleaseWhenComplete(
        Task task, AsyncServiceScope scope, CancellationTokenSource cts, ILoggingAdapter log)
    {
        // TaskScheduler.Default: this may run after the actor that started it has stopped.
        _ = task.ContinueWith(async t =>
        {
            try
            {
                if (t.IsFaulted)
                    log.Warning(t.Exception, "Effect failed after it had already timed out");
                cts.Dispose();
                await scope.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                log.Error(ex, "Failed to dispose the DI scope of a timed-out effect");
            }
        }, CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default).Unwrap();
    }

    private static void EnsureScheduled(ReminderProtocol.ReminderScheduled result)
    {
        if (result.ResponseCode != ReminderScheduleResponseCode.Success)
            throw new InvalidOperationException(
                $"Failed to schedule reminder [{result.Key}]: {result.ResponseCode} {result.Message}");
    }

    /// <summary>
    /// Uses the sharding passivation protocol in both hosting modes: the parent (shard or
    /// local entity host) stops buffering for this entity and sends <see cref="StopEntity"/> back.
    /// </summary>
    /// <remarks>
    /// Sender must be explicit: this runs inside an async persistence callback where the
    /// implicit sender isn't reliably Self, and the shard identifies the entity by Sender.
    /// </remarks>
    private void Passivate() => Context.Parent.Tell(new Passivate(StopEntity.Instance), Self);

    #endregion

    #region Observers

    /// <summary>What started a decision. The default is a plain command.</summary>
    /// <param name="Kind">The kind of cause.</param>
    /// <param name="Key">The key of the timer that fired.</param>
    /// <param name="Sequence">The id of the effect whose answer it is.</param>
    /// <param name="Command">The command that was decided. It stays a <typeparamref name="TCommand"/> until an observer needs it.</param>
    /// <param name="HasCommand">False when the library decided without a command.</param>
    /// <param name="Headers">The headers that travelled beside the command, or null. They go to the decision's effects and to the observers.</param>
    private readonly record struct Trigger(
        CauseKind Kind, string? Key, long Sequence, TCommand? Command, bool HasCommand,
        ImmutableDictionary<string, string>? Headers)
    {
        /// <summary>No command and no events: a write of library records only.</summary>
        public static Trigger None => default;

        /// <summary>The library's own work after recovery, decided with no command.</summary>
        public static Trigger AfterRecovery => new(CauseKind.AfterRecovery, null, 0, default, false, null);

        public static Trigger FromCommand(TCommand command, ImmutableDictionary<string, string>? headers) =>
            new(CauseKind.Command, null, 0, command, true, headers);

        public static Trigger FromTimer(string key, TCommand command, ImmutableDictionary<string, string>? headers) =>
            new(CauseKind.Timer, key, 0, command, true, headers);

        public static Trigger FromWork(long sequence, ImmutableDictionary<string, string>? headers) =>
            new(CauseKind.WorkAnswer, null, sequence, default, false, headers);
    }

    // The public work ID uses the journal sequence of the stored request.
    private string WorkIdText(long sequence) => $"{EntityType.Value}/{_entityId.Value}/{sequence}";

    // Each Observe method checks for observers first, and builds nothing when there are none. The caller passes only
    // values it already has.

    /// <summary>Reports an event that the write just stored. LastSequenceNr is its number: call it from the persist handler.</summary>
    private void ObserveEvent(object entry, Trigger trigger)
    {
        if (_observers.Length == 0) return;

        var cause = trigger.Kind switch
        {
            CauseKind.Timer => new EventCause(CauseKind.Timer, trigger.Key),
            CauseKind.WorkAnswer => new EventCause(CauseKind.WorkAnswer, WorkIdText(trigger.Sequence)),
            CauseKind.AfterRecovery => new EventCause(CauseKind.AfterRecovery, null),
            _ => new EventCause(CauseKind.Command, null),
        };
        var saved = new EventSaved(EntityType, _entityId, LastSequenceNr, Unwrap(entry)!,
            trigger.HasCommand ? Unwrap(trigger.Command) : null, cause, _timeProvider.Now, trigger.Headers ?? ImmutableDictionary<string, string>.Empty);
        foreach (var observer in _observers)
        {
            try
            {
                observer.EventSaved(in saved);
            }
            catch (Exception error)
            {
                LogObserverFailure(observer, error);
            }
        }
    }

    private ImmutableDictionary<string, string>? FireTimer(string key)
    {
        var headers = key.StartsWith(Handled<TCommand, TEvent>.ReservedKeyPrefix, StringComparison.Ordinal)
            ? null
            : _headerPropagation.InjectForTimer(EntityType, _entityId, key, _log);
        ObserveTimer(key, TimerStage.Fired, due: null, _timeProvider.Now, headers);
        return headers;
    }

    private void ObserveTimer(
        string key, TimerStage stage, DateTimeOffset? due, DateTimeOffset at, ImmutableDictionary<string, string>? headers)
    {
        // The library's own reminders (the wake of pending effects, a workflow's wake) are never reported.
        if (_observers.Length == 0 || key.StartsWith(Handled<TCommand, TEvent>.ReservedKeyPrefix, StringComparison.Ordinal)) return;

        var observed = new TimerObserved(EntityType, _entityId, key, stage, due, at, headers ?? ImmutableDictionary<string, string>.Empty);
        foreach (var observer in _observers)
        {
            try
            {
                observer.TimerMoved(in observed);
            }
            catch (Exception error)
            {
                LogObserverFailure(observer, error);
            }
        }
    }

    // A union is shown as the case it holds.
    private static object? Unwrap(object? value) => value is IUnion { Value: { } inner } ? inner : value;

    private void LogObserverFailure(IDurableObserver observer, Exception error) =>
        _log.Warning(error, "Observer {0} threw for entity [{1}/{2}]. The entity is not affected.",
            observer.GetType().Name, EntityType.Value, _entityId.Value);

    #endregion

    #region Reminder acknowledgement

    // Ack/Nack are fire-and-observe: a failed ack only risks a duplicate delivery, which
    // deciders must already tolerate, so it shouldn't block the entity's mailbox.
    private void AckReminder(ReminderEnvelope envelope)
    {
        var log = _log;
        _ = Reminders.AckAsync(envelope).ContinueWith(t =>
        {
            if (t.IsFaulted)
                log.Warning(t.Exception, "Failed to ack reminder {0}; it may be redelivered", envelope.Key);
            else if (t.Result.ResponseCode == ReminderAckResponseCode.NotFound)
                log.Debug("Ack for superseded or removed reminder {0} returned NotFound: {1}", envelope.Key, t.Result.Message);
            else if (t.Result.ResponseCode != ReminderAckResponseCode.Success)
                log.Warning("Ack for reminder {0} returned {1}: {2}", envelope.Key, t.Result.ResponseCode, t.Result.Message);
        }, TaskScheduler.Default);
    }

    private void NackReminder(ReminderEnvelope envelope, string reason)
    {
        var log = _log;
        _ = Reminders.NackAsync(envelope, reason).ContinueWith(t =>
        {
            if (t.IsFaulted)
                log.Warning(t.Exception, "Failed to nack reminder {0}", envelope.Key);
        }, TaskScheduler.Default);
    }

    #endregion

    #region State subscriptions

    /// <summary>
    /// Adds a watcher to the subscribers, watches it, and sends it the current state. A second subscribe from the
    /// same watcher only sends the state again.
    /// </summary>
    private void Subscribe(IActorRef subscriber)
    {
        if (subscriber.IsNobody() || subscriber.Equals(Context.System.DeadLetters)) return;

        if ((_subscribers ??= []).Add(subscriber))
            Context.Watch(subscriber);
        subscriber.Tell(new EntityStateReply(State!, LastSequenceNr), Self);
    }

    /// <summary>Sends the state to each subscriber. One message for all of them.</summary>
    /// <remarks>Sender is explicit: this runs inside an async persistence callback.</remarks>
    private void Publish()
    {
        if (_subscribers is not { Count: > 0 }) return;

        var snapshot = new EntityStateReply(State!, LastSequenceNr);
        foreach (var subscriber in _subscribers)
            subscriber.Tell(snapshot, Self);
    }

    #endregion

    #region Snapshots

    private void MaybeSnapshot()
    {
        if (_options.SnapshotEvery <= 0) return;
        if (LastSequenceNr - _lastSnapshotSequenceNr < _options.SnapshotEvery) return;

        _lastSnapshotSequenceNr = LastSequenceNr;
        // The pending effects go with the state: with events deleted on snapshot, their records can be gone from the journal.
        SaveSnapshot(new EntitySnapshot(State!, [.. _pending.Values]));
    }

    private void HandleSnapshotSaved(SaveSnapshotSuccess success)
    {
        // Snapshots are taken roughly every SnapshotEvery events, so this keeps approximately
        // the newest KeepSnapshots of them. Every retained snapshot has SeqNr > cutoff, so
        // deleting events <= cutoff always preserves a recoverable path.
        var cutoff = success.Metadata.SequenceNr - (long)_options.SnapshotEvery * Math.Max(1, _options.KeepSnapshots);
        if (cutoff <= 0) return;

        DeleteSnapshots(new SnapshotSelectionCriteria(cutoff));
        if (_options.DeleteEventsOnSnapshot) DeleteMessages(cutoff);
    }

    #endregion

    protected override void PreRestart(Exception reason, object message)
    {
        // A deferred stop must outlive a restart: the host buffers this entity's messages until it stops.
        if (_stopRequested) Self.Tell(StopEntity.Instance, ActorRefs.NoSender);

        // A restart sends no Terminated, so the watchers would not know to subscribe again. Each subscribe is sent
        // again, from its watcher, and the next instance answers it with its recovered state.
        if (_subscribers is not null)
            foreach (var subscriber in _subscribers)
                Self.Tell(SubscribeToState.Instance, subscriber);

        base.PreRestart(reason, message);
    }

    protected override void PostStop()
    {
        _lifetime.Cancel();
        base.PostStop();
    }

    /// <summary>The result of an attempt, sent by the entity to itself.</summary>
    /// <param name="Sequence">The sequence number of a recorded work request, or 0 for workflow work.</param>
    /// <param name="Attempt">The attempt of recorded work, or 0 for workflow work.</param>
    /// <param name="Headers">The headers the work ran with. Workflow outcomes carry them into the next decision.</param>
    private sealed record EffectCompleted(
        CancellationToken Incarnation, object Effect, object? Outcome, Exception? Failure, IActorRef Origin, Func<Exception, object?>? Failed,
        ImmutableDictionary<string, string>? Headers, long Sequence = 0, int Attempt = 0)
        : INoSerializationVerificationNeeded;

    /// <summary>The durable wake found a pending work request ready to retry.</summary>
    private sealed record RetryDue(long Sequence, int Attempt) : INoSerializationVerificationNeeded;

    private sealed record IssuedWork(IStoredWork Record)
    {
        public long Sequence { get; set; }
    }
}
