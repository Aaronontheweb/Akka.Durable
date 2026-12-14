using System.Diagnostics.CodeAnalysis;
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
/// Runs under an entity activation in both local and sharded hosting.
/// </remarks>
internal sealed partial class EntityActor<TState, [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand, TEvent> : DurablePersistentActor, IWithTimers
{
    public ITimerScheduler Timers { get; set; } = null!;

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
    private readonly EntityActivation.RecoveryState? _recovery;

    // Cancelled when this incarnation stops. Recovery resumes work from the journal and ignores late outcomes.
    private readonly CancellationTokenSource _lifetime = new();

    // Recorded work that has not settled, by id. Kept by the persist handlers
    // and rebuilt in recovery from the journal records and the snapshot.
    private readonly SortedDictionary<long, PendingWork> _pending = [];

    // Who the continuation of pending work replies to: the sender of the command that issued it. Dead letters after a
    // restart. Kept in memory only.
    private readonly Dictionary<long, IActorRef> _origins = [];

    // When the next attempt of pending work is due, in this incarnation.
    private readonly Dictionary<long, (DateTimeOffset At, bool IsTry)> _retryAt = [];

    // True while this incarnation knows the wake reminder is stored. It is stored before the first write that leaves an
    // work pending, and removed once nothing is pending.
    private bool _wakeStored;

    // When the stored wake is due. A write that issues work with an earlier next attempt stores it again.
    private DateTimeOffset _wakeDue = DateTimeOffset.MaxValue;

    // Created lazily so entities that never touch reminders don't require them to be configured.
    private IReminderClient? _reminderClient;

    // Tracks only occurrences held by the user stash. Scheduler retries must not add another copy.
    private HashSet<(ReminderKey Key, DateTimeOffset Due)>? _stashedReminders;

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
        : this(entityId, definition, services, timeProvider, recovery: null)
    {
    }

    public EntityActor(EntityId entityId, EntityDefinition<TState, TCommand, TEvent> definition,
        IServiceProvider services, ITimeProvider timeProvider, EntityActivation.RecoveryState? recovery)
    {
        _entityId = entityId;
        _definition = definition;
        _services = services;
        _timeProvider = timeProvider;
        _recovery = recovery;
        _recovery?.Begin();
        _options = definition.Options ?? EntityOptions.Default;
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
        new(_entityId, EntityType, _timeProvider.Now);

    #region Recovery

    private void Recovers()
    {
        Recover<SnapshotOffer>(offer =>
        {
            switch (offer.Snapshot)
            {
                case EntitySnapshot snapshot when snapshot.State is TState ||
                    (snapshot.State is null && default(TState) is null):
                    State = (TState)snapshot.State!;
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
            try
            {
                if (_definition.StepWorkflow is not null) RestoreStepWake();
                ContinuePendingWork();
            }
            catch (Exception error)
            {
                // RecoveryCompleted runs at the command boundary, where Akka.Persistence leaves stopping to us.
                OnRecoveryFailure(error);
                Context.Stop(Self);
                return;
            }
            _recovery?.Complete();
            _log.Debug("Recovery completed at SeqNr {0}", LastSequenceNr);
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

    protected override void OnRecoveryFailure(Exception reason, object? message = null)
    {
        _recovery?.Fail(reason.Message);
        EntityMetrics.RecoveryFailed(EntityType);
        _log.Error(reason, "Entity [{0}] cannot recover at sequence number {1}. {2}", PersistenceId, LastSequenceNr, reason.Message);
    }

    private void ContinuePendingWork()
    {
        if (_pending.Count > 0)
            _wakeStored = true;

        var exhausted = new List<(PendingWork, WorkStage)>();
        foreach (var pending in _pending.Values)
        {
            Validate(pending.Work, recovering: true);

            var policy = PolicyOf(pending.Work);
            if (!policy.Allows(pending.Attempt + 1))
                // The last permitted attempt started in an earlier incarnation and its result was never applied.
                exhausted.Add((pending, WorkStage.OutcomeUnknown));
            else if (IsHead(pending))
                // Work that never started is due now. Started work waits for the attempt that may still run.
                _retryAt[pending.Sequence] = RetryWakeAt(pending.Work, pending.Attempt == 0
                    ? _timeProvider.Now
                    : NextAttemptAt(pending.StartedAt, policy, pending.Attempt));
            // Other work waits for the work before it to the same receiver.
        }

        FinishInOrder(exhausted, Context.System.DeadLetters, then: () =>
        {
            if (_pending.Count > 0) RunWhileStashing(TryStoreWakeAsync);
        });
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
        Command<GetEntityState>(_ => Sender.Tell(new EntityStateReply(StateForRead(), LastSequenceNr)));

        // A state subscription. Registering and the first snapshot are one message, so no write falls between them.
        // Stashed like the read, so the first snapshot is the state the read would return.
        Command<SubscribeToState>(_ => Subscribe(Sender));
        Command<Terminated>(terminated => _subscribers?.Remove(terminated.ActorRef));

        Command<GetPendingWork>(_ => Sender.Tell(new PendingWorkReply([.. _pending.Values
            .Select(pending => pending.Work)
            .GroupBy(work => work.Operation)
            .Select(group => new PendingWorkGroup(group.Key, group.Count()))])));

        // Before Command<TCommand>: a command that travels with headers is unwrapped here.
        if (_definition.StepWorkflow is not null)
        {
            Command<RunStart>(request => StartStepRun(request, Sender, headers: null));
            Command<RunSignal>(signal => SignalStepRun(signal, Sender, headers: null));
        }
        Command<Carried>(carried => HandleForeign(carried.Command, Sender, carried.Headers));

        Command<EffectCompleted>(HandleEffectCompleted);
        Command<TryLingers>(Lingering);
        Command<ExpireWaitingWork>(_ => ExpireWaiting());
        Command<RetryDue>(HandleRetryDue);
        Command<ContinueWork>(continuation =>
        {
            if (continuation.Incarnation == _lifetime.Token && _pending.TryGetValue(continuation.Sequence, out var pending) &&
                pending.Attempt == continuation.Attempt)
                ContinueOutcome(pending, OriginOf(pending.Sequence), continuation);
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

        Command<TCommand>(command => HandleCommand(command, Sender, reminder: null, headers: null));

        // Last: a message of any other type is a command only if the definition says how (Accepts).
        Command<object>(message => HandleForeign(message, Sender, headers: null));
    }

    private void HandleCommand(TCommand command, IActorRef origin, ReminderEnvelope? reminder,
        ImmutableDictionary<string, string>? headers)
    {
        Decision<TCommand, TEvent> decision;
        try
        {
            decision = _definition.Decide(State, command, NewContext());
            if (decision.Value is null)
                throw new InvalidOperationException($"Returned an uninitialized decision for command {command}.");
        }
        catch (Exception error)
        {
            var failure = FailDecision(nameof(_definition.Decide), origin, error);
            if (reminder is not null) NackReminder(reminder, failure.Message);
            throw failure;
        }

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
                if (reminder is not null)
                    (_stashedReminders ??= []).Add((reminder.Key, reminder.DueTimeUtc));
                StopIfRequested();
                break;

        }
    }

    private InvalidOperationException FailDecision(string function, IActorRef origin, Exception error)
    {
        var failure = new InvalidOperationException(
            $"Entity [{EntityType.Value}/{_entityId.Value}] {function} failed. {error.Message}", error);
        if (!origin.IsNobody() && !origin.Equals(Context.System.DeadLetters))
            origin.Tell(new Status.Failure(failure), Self);
        return failure;
    }

    private void HandleReminder(ReminderEnvelope envelope)
    {
        if (_stashedReminders?.Contains((envelope.Key, envelope.DueTimeUtc)) == true) return;

        if (envelope.Message is WorkWake)
        {
            HandleWake(envelope);
            return;
        }

        if (envelope.Message is StepWake wake && _definition.StepWorkflow is not null)
        {
            WakeStepRun(wake.Entry, envelope);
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

    /// <summary>Unwraps a carried command and its headers, or adapts a message accepted by this definition.</summary>
    private void HandleForeign(object message, IActorRef origin, ImmutableDictionary<string, string>? headers)
    {
        if (_definition.StepWorkflow is not null)
        {
            switch (message)
            {
                case RunStart start:
                    StartStepRun(start, origin, headers);
                    break;
                case RunSignal signal:
                    SignalStepRun(signal, origin, headers);
                    break;
                default:
                    if (!origin.IsNobody() && !origin.Equals(Context.System.DeadLetters))
                        origin.Tell(new Status.Failure(new ArgumentException(
                            $"Step workflow [{EntityType.Value}] accepts signals through its run ref. Work answers come from recorded work.")), Self);
                    Unhandled(message);
                    break;
            }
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

    private void HandleEffectCompleted(EffectCompleted completed)
    {
        if (completed.Incarnation != _lifetime.Token) return;
        _inFlight = Math.Max(0, _inFlight - 1);
        _running.Remove(completed.Sequence);
        SettleAttempt(completed);
    }

    private void SettleAttempt(EffectCompleted completed)
    {
        if (!_pending.TryGetValue(completed.Sequence, out var pending) || pending.Attempt != completed.Attempt)
        {
            StopIfRequested();
            return;
        }

        var origin = OriginOf(completed.Sequence);
        if (completed.Failure is WorkflowOutcomePending)
            RetryWork(pending, pending.Work, origin, failure: null, awaitingOutcome: true);
        else if (completed.Failure is { } failure)
        {
            EntityMetrics.WorkAttemptFailed();
            RetryWork(pending, pending.Work, origin, failure);
        }
        else
            FinishWork(pending, WorkStage.Acknowledged, completed.Outcome, origin);
    }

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
    /// <param name="continuation">A completed work result to hold if the decision could not commit.</param>
    /// <param name="thenOnFailure">Continues recovery after a failed decision, when applicable.</param>
    private void Commit(
        Handled<TCommand, TEvent> handled, IActorRef origin, ReminderEnvelope? reminder, Trigger trigger,
        ImmutableArray<object> records = default, Action? then = null, ContinueWork? continuation = null,
        Action? thenOnFailure = null)
    {
        if (handled.RetryRequested)
            throw new InvalidOperationException("Use ctx.RetryLater() only when deciding a work answer.");

        ImmutableArray<TEvent> events = handled.Events.IsDefault ? [] : handled.Events;
        ImmutableArray<EntityEffect> effects = handled.Effects.IsDefault ? [] : handled.Effects;

        var now = _timeProvider.Now;
        var issued = new List<IssuedWork>();
        try
        {
            foreach (var effect in effects)
                if (effect is WorkEffect work)
                    issued.Add(new IssuedWork(Issue(work.Work, now, trigger.Headers)));
        }
        catch (InvalidOperationException error)
        {
            Failed(error, retryDecision: false);
            return;
        }

        // A deadline before the first backstop wakes the entity at the deadline, so work that waits its turn expires on time.
        var earliestIssued = issued.Select(item => RetryWakeAt(item.Record, NextAttemptAt(now, PolicyOf(item.Record), 1)).At)
            .DefaultIfEmpty(DateTimeOffset.MaxValue).Min();
        var storeWake = earliestIssued != DateTimeOffset.MaxValue && (!_wakeStored || earliestIssued < _wakeDue);

        if (storeWake || effects.Any(IsSchedule))
        {
            RunWhileStashing(async () =>
            {
                DateTimeOffset? stepWakeDue = null;
                try
                {
                    foreach (var effect in effects)
                    {
                        if (!IsSchedule(effect)) continue;
                        var due = await ChangeTimerAsync(effect, trigger.Headers);
                        if (effect is ScheduleEffect { Message: StepWake }) stepWakeDue = due;
                    }
                    if (storeWake)
                    {
                        var others = NextWake();
                        await StoreWakeAsync(earliestIssued < others ? earliestIssued : others);
                    }
                }
                catch (Exception error) when (!_lifetime.IsCancellationRequested)
                {
                    Failed(error, retryDecision: true);
                    return;
                }

                Write(events, effects, issued, records, origin, reminder, then, trigger, JournalFailed, stepWakeDue);
            });
            return;
        }

        Write(events, effects, issued, records, origin, reminder, then, trigger, JournalFailed);

        // A journal failure stops or rejects a tell as before. An Ask has a temporary reply address.
        void JournalFailed(Exception error, bool retryDecision) =>
            Failed(error, retryDecision, notify: _definition.StepWorkflow is not null || origin.Path.Parent?.Name == "temp",
                continueRecovery: retryDecision);

        void Failed(Exception error, bool retryDecision, bool notify = true, bool continueRecovery = true)
        {
            _log.Error(error, "Entity [{0}] could not commit the decision.", PersistenceId);
            if (notify && !origin.IsNobody() && !origin.Equals(Context.System.DeadLetters))
                origin.Tell(new Status.Failure(error), Self);
            if (reminder is not null) NackReminder(reminder, error.Message);
            if (retryDecision && continuation is { } retry)
                HoldOutcome(retry);
            ContinueOrStop(continueRecovery ? thenOnFailure : null);
        }
    }

    private static bool IsSchedule(EntityEffect effect) => effect is ScheduleEffect or ScheduleRecurringEffect;

    private Action<Exception, bool>? _writeFailed;

    // The journal reports a rejected batch once for each entry in it.
    private int _rejectionsLeft;

    protected override void OnPersistRejected(Exception cause, object @event, long sequenceNr)
    {
        if (--_rejectionsLeft == 0) ReportWriteFailure(cause, retryDecision: true);
        base.OnPersistRejected(cause, @event, sequenceNr);
    }

    protected override void OnPersistFailure(Exception cause, object @event, long sequenceNr)
    {
        // The journal could have accepted the batch. Akka.Persistence stops this incarnation.
        ReportWriteFailure(cause, retryDecision: false);
        base.OnPersistFailure(cause, @event, sequenceNr);
    }

    private void ReportWriteFailure(Exception cause, bool retryDecision)
    {
        var failed = _writeFailed;
        _writeFailed = null;
        failed?.Invoke(cause, retryDecision);
    }

    private void Write(
        ImmutableArray<TEvent> events, ImmutableArray<EntityEffect> effects, List<IssuedWork> issued,
        ImmutableArray<object> records, IActorRef origin, ReminderEnvelope? reminder, Action? then,
        Trigger trigger, Action<Exception, bool> failed, DateTimeOffset? stepWakeDue = null)
    {
        var batch = ImmutableArray.CreateBuilder<object>(events.Length + (records.IsDefault ? 0 : records.Length) + issued.Count);
        foreach (var @event in events) batch.Add(@event!);
        if (!records.IsDefault) batch.AddRange(records);
        foreach (var item in issued) batch.Add(item.Record);

        // Match work to journal sequence numbers in write order.
        var next = 0;

        // True once one of the decision's events is journaled and applied. Only then do the subscribers get a snapshot.
        var applied = false;
        var previousEntry = State is StepRunState stepRun ? stepRun.Entry : (Guid?)null;

        if (batch.Count == 0)
            RunWhileStashing(Complete);
        else
        {
            _writeFailed = failed;
            _rejectionsLeft = batch.Count;
            PersistAll(batch.ToImmutable(), ApplyEntry, onComplete: () =>
            {
                _writeFailed = null;
                RunWhileStashing(Complete);
            });
        }

        void ApplyEntry(object entry)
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
                    _retryAt.Remove(attempt.Id);
                    break;
                case WorkSettled settled:
                    ApplySettlement(settled);
                    break;
                default:
                    Apply((TEvent)entry);
                    applied = true;
                    ObserveEvent(entry, trigger);
                    break;
            }
        }

        async Task Complete()
        {
            if (batch.Count > 0) MaybeSnapshot();
            var rejected = new List<(PendingWork, WorkStage)>();
            var failure = await DispatchAsync(effects, origin, issued, rejected, trigger.Headers);

            var wakeChanged = false;
            if (State is StepRunState run)
            {
                var previousWake = _stepWakeDue;
                if (run.Finished is not null || run.Entry != previousEntry)
                    _stepWakeDue = stepWakeDue;
                else if (failure is null && reminder?.Message is StepWake)
                    _stepWakeDue = null;
                wakeChanged = previousWake != _stepWakeDue;
            }

            // A subscriber sees the state a read could return once this decision completes.
            if (applied || wakeChanged || (State is StepRunState && batch.Count > 0)) Publish();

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

            // The decisions on rejected work can stop the entity once they are written.
            if (rejected.Count > 0)
            {
                FinishInOrder(rejected, origin, then);
                return;
            }

            ContinueOrStop(then);
        }
    }

    private void ApplySettlement(WorkSettled settled)
    {
        if (!_pending.Remove(settled.Id, out var finished)) return;
        Forget(settled.Id);
        _running.Remove(settled.Id);
        Advance(LineOf(finished.Work));
        _workAlerts.Remove(settled.Id);
        var stage = (WorkStage)settled.Stage;
        if (stage is WorkStage.GaveUp or WorkStage.OutcomeUnknown)
            EntityMetrics.WorkGaveUp(EntityType, finished.Work.Operation);
        ObserveWork(settled.Id, finished.Work, stage, finished.Attempt);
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

        RunWhileStashing(async () =>
        {
            await TryStoreWakeAsync();
            StopIfRequested();
        });
    }

    /// <summary>Runs the rest of a chain of decisions. The chain stops the entity at its end, if its host asked it to.</summary>
    private void ContinueOrStop(Action? then)
    {
        if (then is null) StopIfRequested();
        else then();
    }

    /// <summary>Stops the entity if its host asked it to and no attempt is in flight.</summary>
    private void StopIfRequested()
    {
        if (_stopRequested && _inFlight == 0) Context.Stop(Self);
    }

    #endregion

    private IActorRef OriginOf(long sequence) =>
        _origins.TryGetValue(sequence, out var origin) ? origin : Context.System.DeadLetters;

    private void Forget(long sequence)
    {
        _origins.Remove(sequence);
        _retryAt.Remove(sequence);
        _stepWorkErrors.Remove(sequence);
    }

    private void HandleRetryDue(RetryDue due)
    {
        if (!_pending.TryGetValue(due.Sequence, out var pending) || pending.Attempt != due.Attempt - 1 ||
            !_retryAt.ContainsKey(due.Sequence))
            return;

        // Earlier work for the same receiver is still pending: this work starts when that settles.
        if (!IsHead(pending))
        {
            _retryAt.Remove(due.Sequence);
            return;
        }

        var origin = OriginOf(due.Sequence);
        var attempt = new WorkAttemptStarted(due.Sequence, due.Attempt, _timeProvider.Now);
        Commit(Decisions.None<TCommand, TEvent>(), origin, reminder: null, Trigger.None, [attempt],
            then: () =>
            {
                var rejected = new List<(PendingWork, WorkStage)>();
                StartAttempt(due.Sequence, rejected);
                FinishInOrder(rejected, origin);
            });
    }

    private void StartAttempt(long sequence, List<(PendingWork, WorkStage)> rejected)
    {
        // Work that waits for earlier work to the same receiver (attempt 0) starts when that work settles.
        if (_pending.TryGetValue(sequence, out var pending) && pending.Attempt > 0 &&
            StartWork(pending, pending.Work) is { } stage)
            rejected.Add((pending, stage));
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
        RunWhileStashing(async () =>
        {
            var now = _timeProvider.Now;
            if (envelope.Message is WorkWake { At: { } at } && at > now) now = at;
            var ready = _retryAt.Where(retry => retry.Value.At <= now)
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
            Self.Tell(ExpireWaitingWork.Instance, Self);
            StopIfRequested();
        });
    }

    private DateTimeOffset NextWake()
    {
        var earliest = DateTimeOffset.MaxValue;
        foreach (var pending in Heads())
        {
            // Work at the head that has not started waits for a timed-out attempt that still runs. The wake is a
            // backstop for a crash: after it, recovery starts that work.
            var due = _retryAt.TryGetValue(pending.Sequence, out var at)
                ? at.At : pending.Attempt == 0 ? _timeProvider.Now + _options.WorkTimeout
                : NextAttemptAt(pending.StartedAt, PolicyOf(pending.Work), pending.Attempt);
            if (due < earliest) earliest = due;
        }
        if (WaitingDeadline() is { } deadline && deadline < earliest) earliest = deadline;

        return earliest;
    }

    private DateTimeOffset NextWakeAfterDelivery(DateTimeOffset now)
    {
        var earliest = DateTimeOffset.MaxValue;
        foreach (var pending in Heads())
        {
            var policy = PolicyOf(pending.Work);
            var due = _retryAt.TryGetValue(pending.Sequence, out var at)
                ? at.At > now ? at.At : NextAttemptAt(now, policy, pending.Attempt + 1)
                : pending.Attempt == 0 ? now + _options.WorkTimeout
                : NextAttemptAt(pending.StartedAt, policy, pending.Attempt);
            if (due <= now)
                due = now + WakeMargin;
            if (due < earliest)
                earliest = due;
        }
        if (WaitingDeadline() is { } deadline)
        {
            var due = deadline <= now ? now + WakeMargin : deadline;
            if (due < earliest) earliest = due;
        }
        return earliest;
    }

    private async Task StoreWakeAsync(DateTimeOffset due)
    {
        var now = _timeProvider.Now;
        if (due < now) due = now;
        EnsureScheduled(await Reminders.ScheduleSingleReminderAsync(
            new ReminderKey(WorkWake.Key), due, new WorkWake(due), ReminderRetryPolicy.UntilAcknowledged,
            ct: _lifetime.Token));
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
    /// <param name="rejected">Receives the work that a guard or a deadline refused, in order.</param>
    /// <param name="headers">The headers of the command that was decided, or null.</param>
    private async Task<Exception?> DispatchAsync(
        ImmutableArray<EntityEffect> effects, IActorRef origin, IReadOnlyList<IssuedWork> issued,
        List<(PendingWork, WorkStage)> rejected, ImmutableDictionary<string, string>? headers)
    {
        var recorded = 0;
        foreach (var effect in effects)
        {
            switch (effect)
            {
                case WorkEffect:
                    StartAttempt(issued[recorded++].Sequence, rejected);
                    break;

                case ReplyEffect reply:
                    origin.Tell(reply.Response, Self);
                    break;

                case FailEffect failure:
                    origin.Tell(new Status.Failure(new EntityRequestFailedException(failure.Reason)), Self);
                    break;

                case ScheduleEffect:
                case ScheduleRecurringEffect:
                    break;

                case CancelTimerEffect cancel:
                    try
                    {
                        await ChangeTimerAsync(effect, headers);
                    }
                    catch (Exception error) when (!_lifetime.IsCancellationRequested)
                    {
                        if (_definition.StepWorkflow is null) return error;
                        _log.Warning(error, "Could not cancel the stale step wake {0} for {1}.", cancel.Key, PersistenceId);
                    }
                    break;

                case UnstashAllEffect:
                    Stash.UnstashAll();
                    _stashedReminders?.Clear();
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

    private async Task<DateTimeOffset?> ChangeTimerAsync(EntityEffect effect, ImmutableDictionary<string, string>? headers)
    {
        switch (effect)
        {
            case ScheduleEffect schedule:
                var now = _timeProvider.Now;
                var due = schedule.DueAt ?? now + schedule.Delay;
                // A past date is due now. Otherwise a delivery window counts the time before this decision and can expire it.
                if (due < now) due = now;
                EnsureScheduled(await Reminders.ScheduleSingleReminderAsync(
                    new ReminderKey(schedule.Key),
                    due,
                    schedule.Message,
                    ReminderRetryPolicy.UntilAcknowledged,
                    ct: _lifetime.Token));
                ObserveTimer(schedule.Key, TimerStage.Set, due, now, headers);
                return due;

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
                if (cancelled.ResponseCode is not (ReminderCancelResponseCode.Success or ReminderCancelResponseCode.NotFound))
                    throw new InvalidOperationException(
                        $"Failed to cancel reminder [{cancel.Key}]: {cancelled.ResponseCode} {cancelled.Message}");

                break;
        }

        return null;
    }

    private void StartHandler(
        AsyncServiceScope scope, Func<CancellationToken, Task<object?>> invoke, string operation,
        long sequence, int attempt, ImmutableDictionary<string, string>? headers, string? line = null)
    {
        var self = Self;
        var lifetime = _lifetime.Token;
        var log = _log;
        _inFlight++;
        _ = InvokeAsync(scope, (_, ct) => invoke(ct), headers, line).ContinueWith(t =>
        {
            // This incarnation is gone. Its successor recovers the pending work.
            if (lifetime.IsCancellationRequested) return;

            if (t.IsCompletedSuccessfully)
            {
                self.Tell(new EffectCompleted(lifetime, t.Result.Result, t.Result.Failure, sequence, attempt), self);
            }
            else
            {
                log.Error(t.Exception, "The outcome of work {0} could not be observed", operation);
                // Retire the in-flight attempt. Recorded work counts this as a failure.
                self.Tell(new EffectCompleted(lifetime, null, t.Exception, sequence, attempt), self);
            }
        }, TaskScheduler.Default);
    }

    private readonly record struct EffectOutcome(object? Result, Exception? Failure);

    /// <summary>
    /// Runs one piece of service work inside <paramref name="scope"/> under a time budget. Never throws for the
    /// work's own failure or timeout; those come back in the outcome. Disposes the scope once the work has
    /// really finished, which can be after a timeout.
    /// </summary>
    /// <param name="scope">The service scope that owns the work's dependencies.</param>
    /// <param name="invoke">Runs the work in that scope.</param>
    /// <param name="headers">The headers the propagators restore inside the task that runs the work, or null.</param>
    /// <param name="line">The receiver of the work. Its next work waits while a timed-out attempt still runs.</param>
    private async Task<EffectOutcome> InvokeAsync(
        AsyncServiceScope scope,
        Func<IServiceProvider, CancellationToken, Task<object?>> invoke,
        ImmutableDictionary<string, string>? headers,
        string? line = null)
    {
        var limit = _options.WorkTimeout;
        var self = Self;
        var incarnation = _lifetime.Token;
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
                // The receiver's next work waits until this attempt really ends. Told before the outcome, so the
                // entity knows of it before the attempt settles.
                if (line is not null) self.Tell(new TryLingers(incarnation, line, Ended: false), self);
                ReleaseWhenComplete(task, scope, cts, _log,
                    line is null ? null : () => self.Tell(new TryLingers(incarnation, line, Ended: true), self));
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
        Task task, AsyncServiceScope scope, CancellationTokenSource cts, ILoggingAdapter log, Action? ended = null)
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
            finally
            {
                ended?.Invoke();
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
        public static Trigger WithHeaders(ImmutableDictionary<string, string>? headers) => None with { Headers = headers };
        public static Trigger ForWake(string key, ImmutableDictionary<string, string>? headers) =>
            new(CauseKind.Timer, key, 0, default, false, headers);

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
        _ = NackAsync(Reminders);

        async Task NackAsync(IReminderClient reminders)
        {
            ReminderProtocol.ReminderNackResponse response;
            try
            {
                response = await reminders.NackAsync(envelope, reason).ConfigureAwait(false);
            }
            catch (Exception error)
            {
                _log.Warning(error, "Failed to nack reminder {0}", envelope.Key);
                return;
            }

            if (response.ResponseCode == ReminderNackResponseCode.Error)
                _log.Warning("Failed to nack reminder {0}: {1}", envelope.Key, response.Message);
            if (response.ResponseCode != ReminderNackResponseCode.RetryScheduled || response.AttemptCount % 10 != 0) return;

            _log.Error("Entity [{0}/{1}] refused reminder [{2}] on attempt {3}: {4}. The next try is at {5:O}.",
                EntityType.Value, _entityId.Value, envelope.Key.Name, response.AttemptCount, reason, response.NextAttemptAtUtc);
        }
    }

    #endregion

    #region State subscriptions

    private object? StateForRead() => State is StepRunState run
        ? new StepRunView(run.Step, run.Finished, _stepWakeDue, [.. _pending.Values.Select(pending => new StepPendingWork(
            pending.Work is StoredEffect effect ? effect.Effect : ((StoredSignal)pending.Work).Signal,
            pending.Attempt,
            _retryAt.TryGetValue(pending.Sequence, out var retry) && retry.IsTry ? retry.At : null,
            _stepWorkErrors.GetValueOrDefault(pending.Sequence)))])
        : State;

    /// <summary>
    /// Adds a watcher to the subscribers, watches it, and sends it the current state. A second subscribe from the
    /// same watcher only sends the state again.
    /// </summary>
    private void Subscribe(IActorRef subscriber)
    {
        if (subscriber.IsNobody() || subscriber.Equals(Context.System.DeadLetters)) return;

        if ((_subscribers ??= []).Add(subscriber))
            Context.Watch(subscriber);
        subscriber.Tell(new EntityStateReply(StateForRead(), LastSequenceNr), Self);
    }

    /// <summary>Sends the state to each subscriber. One message for all of them.</summary>
    /// <remarks>Sender is explicit: this runs inside an async persistence callback.</remarks>
    private void Publish()
    {
        if (_subscribers is not { Count: > 0 }) return;

        var snapshot = new EntityStateReply(StateForRead(), LastSequenceNr);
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
        SaveSnapshot(new EntitySnapshot(State, [.. _pending.Values]));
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

    private sealed record EffectCompleted(CancellationToken Incarnation, object? Outcome, Exception? Failure, long Sequence, int Attempt)
        : INoSerializationVerificationNeeded;

    /// <summary>The durable wake found a pending work request ready to retry.</summary>
    private sealed record RetryDue(long Sequence, int Attempt) : INoSerializationVerificationNeeded;

    private sealed record IssuedWork(IStoredWork Record)
    {
        public long Sequence { get; set; }
    }
}
