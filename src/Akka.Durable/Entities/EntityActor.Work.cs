using System.Collections.Immutable;
using Akka.Actor;
using Akka.Event;
using Akka.Reminders;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable;

internal sealed partial class EntityActor<TState, TCommand, TEvent>
{
    private readonly Dictionary<long, DateTimeOffset> _workAlerts = [];

    // Work whose attempt runs in this incarnation.
    private readonly HashSet<long> _running = [];

    // Timed-out attempts that still run, by receiver. The next work for that receiver waits for them.
    private readonly Dictionary<string, int> _lingering = [];
    private readonly Dictionary<long, string> _stepWorkErrors = [];
    private bool _retryWakeWriteFailed;
    private IStoredWork Issue(WorkItem item, DateTimeOffset now, ImmutableDictionary<string, string>? headers)
    {
        var stored = WorkRuntime.Store(item, now, headers);
        Validate(stored, recovering: false);
        return stored;
    }

    private EffectRegistration<TState>? Registration(IStoredWork work) =>
        work is StoredEffect effect ? _definition.EffectFor(effect.Effect.GetType()) : null;

    private static object EffectOf(IStoredWork work) => ((StoredEffect)work).Effect;

    private RetryPolicy PolicyOf(IStoredWork work) => work switch
    {
        StoredEffect effect => _definition.EffectFor(effect.Effect.GetType()).Retry,
        StoredAsk ask => new UnboundedRetry(ask.FirstWait, ask.MaxWait),
        _ => Retry.Default,
    };

    private void Validate(IStoredWork work, bool recovering)
    {
        switch (work)
        {
            case StoredEffect effect:
                var registration = Registration(work)!;
                registration.Validate(EntityType);
                registration.ValidateService(_services);
                if (!recovering) EnsureWorkSerializer(work, effect.Effect);
                if (registration.Start?.Invoke(effect.Effect) is { } workflowStart)
                    ValidateStart(work, workflowStart.Type.Value, workflowStart.Input, recovering);
                break;
            case StoredAsk ask:
                ValidateTarget(ask.EntityType, workflow: false, ask.Command, isInput: false);
                if (!recovering) EnsureWorkSerializer(work, ask.Command);
                break;
            case StoredSignal signal:
                ValidateTarget(signal.WorkflowType, workflow: true, signal.Signal, isInput: false);
                if (!recovering) EnsureWorkSerializer(work, signal.Signal);
                ValidateSignalOutcome(signal, signal.Delivered, "delivered", recovering);
                ValidateSignalOutcome(signal, signal.NotDelivered, "notDelivered", recovering);
                break;
            case StoredStart start:
                ValidateStart(work, start.WorkflowType, start.Input, recovering);
                break;
        }
    }

    private object ConvertSignalOutcome(object outcome, string argument) =>
        _definition.StepWorkflow is { } workflow
            ? workflow.SignalOutcome(outcome, argument)
            : _definition.ConvertSignalOutcome(outcome, argument);

    private void ValidateSignalOutcome(StoredSignal signal, object? stored, string argument, bool recovering)
    {
        if (WorkValues.Decode(stored) is not { } outcome) return;
        ConvertSignalOutcome(outcome, argument);
        if (!recovering) EnsureWorkValueSerializer(signal, outcome);
    }

    private void ValidateStart(IStoredWork work, string name, object input, bool recovering)
    {
        ValidateTarget(name, workflow: true, input, isInput: true);
        var workflow = WorkTargetRoute.Get(Context.System, workflow: true, name);
        if (!recovering)
        {
            EnsureWorkSerializer(work, input);
            workflow.Step?.RequireInitial(input);
        }
    }

    private void ValidateTarget(string name, bool workflow, object payload, bool isInput)
    {
        var route = WorkTargetRoute.Get(Context.System, workflow, name);
        var type = isInput ? route.Input! : route.Protocol;
        var valid = route.Step is { } step
            ? isInput ? step.AcceptsStart(payload) : step.AcceptsSignal(payload)
            : type.IsInstanceOfType(payload) && payload is not System.Runtime.CompilerServices.IUnion { Value: null };
        if (!valid)
            throw new InvalidOperationException($"Work addressed to '{name}' must carry a valid {type}.");
    }

    private void EnsureWorkValueSerializer(IStoredWork work, object? value)
    {
        if (WorkValues.Encode(value) is not IWorkScalar)
            EnsureWorkSerializer(work, value);
    }

    private void EnsureWorkSerializer(IStoredWork work, object? value)
    {
        if (value is not null && !DurableEntityHostingExtensions.HasOwnSerializer(Context.System.Serialization, value.GetType()))
            throw new InvalidOperationException($"Work '{work.Operation}' carries a {value.GetType()}, which has no bound serializer. " +
                "Include the type in an Akka serializer (for example, with [AkkaSerializerIncludes<T>]) " +
                "and register it with WithCustomSerializer before issuing the work.");
    }

    /// <summary>
    /// The receiver of a work item. An entity's work for one receiver runs one item at a time, in the order it was
    /// issued: the effect type for an effect, the target entity for an ask, and the target workflow for a signal.
    /// </summary>
    /// <remarks>
    /// A workflow's start has a receiver of its own, for each workflow. A signal to a workflow that has not started can
    /// wait for the start, so the start must never wait behind the signal. An effect that starts a workflow stays
    /// pending until that workflow finishes, so its receiver is that one workflow, not the effect type.
    /// </remarks>
    private string LineOf(IStoredWork work) => work switch
    {
        StoredEffect effect when _definition.Effects.TryGetValue(effect.Effect.GetType(), out var registration) &&
                                 registration.Start?.Invoke(effect.Effect) is { } start =>
            $"start:{start.Type.Value}/{start.Id.Value}",
        StoredEffect effect => "effect:" + (effect.Effect.GetType().FullName ?? effect.Effect.GetType().Name),
        StoredAsk ask => $"entity:{ask.EntityType}/{ask.EntityId}",
        StoredSignal signal => $"signal:{signal.WorkflowType}/{signal.WorkflowId}",
        StoredStart start => $"start:{start.WorkflowType}/{start.WorkflowId}",
        _ => "operation:" + work.Operation,
    };

    /// <summary>
    /// True for an entity: its work runs in order per receiver. A step workflow runs the work of one step side by side,
    /// as <c>enterAll</c> asks, and settles a step's work before the next step issues more.
    /// </summary>
    private bool OrdersWork => _definition.StepWorkflow is null;

    /// <summary>True when no earlier work for the same receiver is pending.</summary>
    private bool IsHead(PendingWork pending)
    {
        if (!OrdersWork) return true;
        var line = LineOf(pending.Work);
        foreach (var other in _pending.Values)
        {
            if (other.Sequence >= pending.Sequence) return true;
            if (LineOf(other.Work) == line) return false;
        }
        return true;
    }

    /// <summary>
    /// Records issued work. Its first attempt starts at once when no earlier work for its receiver is pending.
    /// Otherwise it waits with attempt 0 until the work before it settles. Replay applies the same rule, so a
    /// recovered entity knows which work never started.
    /// </summary>
    /// <remarks>
    /// New work also waits while a timed-out attempt for its receiver still runs. Replay cannot see that attempt, so
    /// if the process stops before this work starts, recovery counts its first attempt as started: it is tried again,
    /// or gives up as <see cref="WorkStage.OutcomeUnknown"/> when its policy allows no second attempt.
    /// </remarks>
    private void Track(IStoredWork work, long sequence)
    {
        var line = LineOf(work);
        var waits = OrdersWork && (_pending.Values.Any(other => LineOf(other.Work) == line) ||
                                   (_lingering.TryGetValue(line, out var lingering) && lingering > 0));
        _pending[sequence] = new PendingWork(sequence, work, waits ? 0 : 1, work.Options.IssuedAt);
    }

    /// <summary>The first pending work for each receiver, in issue order.</summary>
    private IEnumerable<PendingWork> Heads()
    {
        if (!OrdersWork)
        {
            foreach (var pending in _pending.Values) yield return pending;
            yield break;
        }

        var seen = new HashSet<string>();
        foreach (var pending in _pending.Values)
            if (seen.Add(LineOf(pending.Work)))
                yield return pending;
    }

    /// <summary>
    /// Starts the next work for a receiver once the work before it has settled and no timed-out attempt of it still
    /// runs. The start goes through <see cref="RetryDue"/>, which records the attempt before it runs.
    /// </summary>
    /// <param name="line">The receiver.</param>
    /// <param name="startedToo">
    /// True after a settlement: the next work also starts if an earlier build started it out of order. False when a
    /// timed-out attempt ends: the first work may be that attempt's own item, whose answer can be waiting for a
    /// decision, so only work that never started is started.
    /// </param>
    private void Advance(string line, bool startedToo = true)
    {
        if (!OrdersWork) return;
        if (_lingering.TryGetValue(line, out var lingering) && lingering > 0) return;
        PendingWork? next = null;
        foreach (var pending in _pending.Values)
        {
            if (LineOf(pending.Work) != line) continue;
            next = pending;
            break;
        }

        if (next is null || _running.Contains(next.Sequence) || _retryAt.ContainsKey(next.Sequence)) return;
        if (next.Attempt > 0 && !startedToo) return;
        _retryAt[next.Sequence] = RetryWakeAt(next.Work, _timeProvider.Now);
        Self.Tell(new RetryDue(next.Sequence, next.Attempt + 1), Self);
    }

    private void Lingering(TryLingers lingers)
    {
        if (lingers.Incarnation != _lifetime.Token) return;
        var count = (_lingering.TryGetValue(lingers.Line, out var current) ? current : 0) + (lingers.Ended ? -1 : 1);
        if (count > 0)
        {
            _lingering[lingers.Line] = count;
            return;
        }

        _lingering.Remove(lingers.Line);
        if (lingers.Ended) Advance(lingers.Line, startedToo: false);
    }

    /// <summary>
    /// When the next wake is due for work that waits for its turn: the earliest deadline (<c>notAfter</c>) among them,
    /// so that work expires on time even while the work before it keeps failing. Null when there is none.
    /// </summary>
    private DateTimeOffset? WaitingDeadline()
    {
        DateTimeOffset? earliest = null;
        foreach (var pending in _pending.Values)
        {
            if (pending.Attempt != 0 || _retryAt.ContainsKey(pending.Sequence)) continue;
            if (DeadlineOf(pending.Work) is not { } deadline) continue;
            var due = deadline.ToUniversalTime().AddTicks(1);
            if (earliest is null || due < earliest) earliest = due;
        }
        return earliest;
    }

    private DateTimeOffset? DeadlineOf(IStoredWork work) =>
        work is StoredEffect effect && _definition.Effects.TryGetValue(effect.Effect.GetType(), out var registration)
            ? registration.Deadline?.Invoke(effect.Effect)
            : null;

    /// <summary>Gives up work that waits for its turn and whose deadline has passed, in issue order.</summary>
    private void ExpireWaiting()
    {
        var now = _timeProvider.Now;
        var expired = new List<(PendingWork, WorkStage)>();
        foreach (var pending in _pending.Values)
            if (pending.Attempt == 0 && !_running.Contains(pending.Sequence) && !_retryAt.ContainsKey(pending.Sequence) &&
                DeadlineOf(pending.Work) is { } deadline && now > deadline)
                expired.Add((pending, WorkStage.Expired));
        if (expired.Count > 0) FinishInOrder(expired, Context.System.DeadLetters);
    }

    private sealed record ExpireWaitingWork : INoSerializationVerificationNeeded
    {
        public static readonly ExpireWaitingWork Instance = new();
    }

    /// <summary>A timed-out attempt still runs (<c>Ended</c> false) or has really ended (true).</summary>
    private sealed record TryLingers(CancellationToken Incarnation, string Line, bool Ended) : INoSerializationVerificationNeeded;

    private void Track(WorkAttemptStarted attempt)
    {
        if (_pending.TryGetValue(attempt.Id, out var pending))
            _pending[attempt.Id] = pending with { Attempt = attempt.Attempt, StartedAt = attempt.At };
    }

    /// <summary>Starts an attempt, or returns the stage at which the work finishes without one.</summary>
    private WorkStage? StartWork(PendingWork pending, IStoredWork work)
    {
        var registration = Registration(work);
        if (registration?.Guard is { } guard && !guard(State, EffectOf(work)))
            return WorkStage.Skipped;

        if (registration?.Deadline?.Invoke(EffectOf(work)) is { } deadline && _timeProvider.Now > deadline)
            return WorkStage.Expired;

        var delivery = new WorkDelivery(WorkIdText(pending.Sequence), pending.Attempt);
        var system = Context.System;
        ObserveWork(pending.Sequence, work, WorkStage.AttemptStarted, pending.Attempt);
        var scope = _services.CreateAsyncScope();
        _running.Add(pending.Sequence);
        StartHandler(scope, ct => DeliverWork(system, work, registration, scope.ServiceProvider, delivery, ct),
            work.Operation, pending.Sequence, pending.Attempt, work.Options.Headers, LineOf(work));
        return null;
    }

    private static async Task<object?> DeliverWork(ActorSystem system, IStoredWork work,
        EffectRegistration<TState>? registration, IServiceProvider services,
        WorkDelivery delivery, CancellationToken cancellationToken)
    {
        var headers = work.Options.Headers;
        switch (work)
        {
            case StoredEffect effect:
                var context = new EffectContext(system, delivery, cancellationToken, headers);
                return await Durable.Invoke(context, () => registration!.Invoke(effect.Effect, services, context)).ConfigureAwait(false);
            case StoredAsk ask:
                await WorkTargetRoute.Get(system, workflow: false, ask.EntityType)
                    .Ask(ask.EntityId, ask.Command, headers, cancellationToken).ConfigureAwait(false);
                return null;
            case StoredStart start:
                await WorkTargetRoute.Get(system, workflow: true, start.WorkflowType).Ask(start.WorkflowId,
                    new RunStart(start.Input), headers, cancellationToken).ConfigureAwait(false);
                return null;
            case StoredSignal signal:
                var recipient = WorkTargetRoute.Get(system, workflow: true, signal.WorkflowType);
                var status = ((RunSignalReply)await recipient.Ask(signal.WorkflowId,
                    new RunSignal(delivery.Id, signal.Signal), headers, cancellationToken).ConfigureAwait(false)).Status;
                if (status == WorkflowSignalStatus.NotStarted && signal.WhenNotStarted == SignalWhenNotStarted.Retry)
                    throw new InvalidOperationException($"Workflow '{signal.WorkflowType}/{signal.WorkflowId}' has not started.");
                return status;
            default:
                throw new InvalidOperationException($"Unknown work '{work.Operation}'.");
        }
    }

    /// <summary>
    /// Decides work that finished without an answer, one item at a time. Each decision sees the state that the one
    /// before it wrote. A step that moved on has already settled its other work, so that work is not decided again.
    /// </summary>
    private void FinishInOrder(List<(PendingWork Work, WorkStage Stage)> items, IActorRef origin, Action? then = null, int index = 0)
    {
        while (index < items.Count && !_pending.ContainsKey(items[index].Work.Sequence)) index++;
        if (index == items.Count)
        {
            ContinueOrStop(then);
            return;
        }

        FinishWork(items[index].Work, items[index].Stage, answer: null, origin,
            then: () => FinishInOrder(items, origin, then, index + 1));
    }

    private void FinishWork(PendingWork pending, WorkStage stage, object? answer, IActorRef origin, Action? then = null, string? error = null)
    {
        if (!stage.IsSettled())
            throw new ArgumentOutOfRangeException(nameof(stage), stage, "Work can finish only at a settled stage.");
        ContinueOutcome(pending, origin,
            new ContinueWork(_lifetime.Token, pending.Sequence, pending.Attempt, stage, answer, _timeProvider.Now, Error: error), then);
    }

    private void ContinueOutcome(PendingWork pending, IActorRef origin, ContinueWork continuation, Action? then = null)
    {
        var work = pending.Work;
        var stage = continuation.Stage;
        var delivery = new WorkDelivery(WorkIdText(pending.Sequence), pending.Attempt);
        Decision<TCommand, TEvent> decision = Decisions.Ignore();
        var function = stage == WorkStage.Acknowledged ? "answer mapper" : "gaveUp mapper";
        var outcome = continuation.Mapped;
        try
        {
            var registration = Registration(work);
            if (outcome is null && stage == WorkStage.Acknowledged && registration?.Answer is { } answer)
                outcome = answer(EffectOf(work), continuation.Answer);
            if (outcome is null && stage != WorkStage.Acknowledged && registration?.GaveUp is { } gaveUp)
            {
                var failure = new WorkGaveUp(GiveUpReason(stage), continuation.At, delivery);
                if (continuation.Error is { } error) failure = failure with { Error = error };
                outcome = gaveUp(EffectOf(work), failure);
            }

            if (outcome is null && stage == WorkStage.Acknowledged && work is StoredSignal signal)
            {
                var (value, argument) = signal.OutcomeFor((WorkflowSignalStatus)continuation.Answer!);
                if (value is not null)
                    outcome = ConvertSignalOutcome(value, argument);
            }

            if (outcome is not null)
            {
                function = "OnOutcome";
                if (_definition.StepWorkflow is { } workflow)
                {
                    var state = (StepRunState)(object)State!;
                    var context = new StepContext(continuation.At);
                    var result = work is StoredSignal
                        ? workflow.AnswerCase(state.Step!, outcome, context)
                        : workflow.Answer(state.Step!, outcome, context);
                    var settled = new WorkSettled(pending.Sequence, (int)stage);
                    var plan = PlanStep(result, signalId: null, state, continuation.At, [settled], pending.Sequence);
                    Commit(plan.Decision, origin, reminder: null, Trigger.FromWork(pending.Sequence, pending.Headers),
                        plan.Records, then, continuation with { Mapped = outcome }, then);
                    return;
                }

                decision = _definition.DecideOutcome(State, outcome,
                    NewContext() with { UtcNow = continuation.At, Work = delivery });
                if (decision is Handled<TCommand, TEvent> { RetryRequested: true } retry &&
                    (stage != WorkStage.Acknowledged || !retry.Events.IsDefaultOrEmpty || !retry.Effects.IsDefaultOrEmpty))
                    throw new InvalidOperationException("Return ctx.RetryLater() by itself when deciding a work answer.");
            }
        }
        catch (Exception error)
        {
            var failure = FailDecision(function, origin, error);
            _log.Error(failure, "Entity [{0}] could not decide the outcome of effect {1} ({2}).",
                PersistenceId, work.Operation, delivery.Id);
            HoldOutcome(continuation with { Mapped = null });
            ContinueOrStop(then);
            return;
        }
        if (decision is Handled<TCommand, TEvent> { RetryRequested: true })
        {
            RetryWork(pending, work, origin, failure: null);
            return;
        }
        if (decision is Stashed)
        {
            Stash.Prepend([new Envelope(continuation with { Mapped = outcome }, Self)]);
            ContinueOrStop(then);
            return;
        }
        Handled<TCommand, TEvent> handled = decision switch
        {
            Handled<TCommand, TEvent> result => result,
            Ignored => Decisions.None<TCommand, TEvent>(),
            _ => throw new InvalidOperationException($"{EntityType.Value}.OnOutcome returned an uninitialized decision for work '{work.Operation}'."),
        };
        Commit(handled, origin, reminder: null, Trigger.FromWork(pending.Sequence, pending.Headers),
            [new WorkSettled(pending.Sequence, (int)stage)], then, continuation with { Mapped = outcome }, then);

    }

    private void HoldOutcome(ContinueWork continuation)
    {
        _origins.Remove(continuation.Sequence);
        // The attempt already completed. Keep its answer and retry only the decision.
        var delay = continuation.NextDelay ?? TimeSpan.FromSeconds(1);
        var next = continuation with { NextDelay = TimeSpan.FromSeconds(Math.Min(delay.TotalSeconds * 2, 60)) };
        Timers.StartSingleTimer(continuation.Sequence, next, delay);
    }

    private void RetryWork(PendingWork pending, IStoredWork work, IActorRef origin, Exception? failure, bool awaitingOutcome = false)
    {
        var policy = PolicyOf(work);
        if (_definition.StepWorkflow is not null && failure is not null)
            _stepWorkErrors[pending.Sequence] = failure.Message;
        if (!policy.Allows(pending.Attempt + 1))
        {
            if (failure is not null)
                _log.Warning(failure, "Work {0} ({1}) gave up after {2} attempts.", work.Operation,
                    WorkIdText(pending.Sequence), pending.Attempt);
            // A timed-out attempt may still have done its work.
            var stage = failure is TimeoutException ? WorkStage.OutcomeUnknown : WorkStage.GaveUp;
            FinishWork(pending, stage, answer: null, origin, error: failure?.Message);
            return;
        }

        var now = _timeProvider.Now;
        var due = now + policy.WaitAfter(pending.Attempt);
        var after = RetryWakeAt(work, due);
        if (!awaitingOutcome && now - work.Options.IssuedAt >= _options.FirstWorkAlertAfter &&
            (!_workAlerts.TryGetValue(pending.Sequence, out var previous) || now - previous >= _options.WorkAlertInterval))
        {
            _workAlerts[pending.Sequence] = now;
            _log.Warning(failure, "Work {0} ({1}) is still failing after {2}. {3}",
                work.Operation, WorkIdText(pending.Sequence), now - work.Options.IssuedAt, work.Options.Description ?? "");
            ObserveWork(pending.Sequence, work, WorkStage.StillFailing, pending.Attempt);
        }

        RunWhileStashing(async () =>
        {
            // Only make the attempt eligible once the reminder store confirms the write.
            try
            {
                if (!_wakeStored || after.At < _wakeDue)
                    await StoreWakeAsync(after.At);
                _retryAt[pending.Sequence] = after;
                if (after.IsTry)
                    ObserveWork(pending.Sequence, work, WorkStage.RetryScheduled, pending.Attempt, due);
                if (_definition.StepWorkflow is not null) Publish();
            }
            catch (Exception error) when (!_lifetime.IsCancellationRequested)
            {
                _log.Error(error, "Could not store the retry reminder for work {0} ({1}).", work.Operation, WorkIdText(pending.Sequence));
                if (!origin.IsNobody() && !origin.Equals(Context.System.DeadLetters))
                    origin.Tell(new Status.Failure(error), Self);

                // Leave the stored backstop in place. The next incarnation derives eligibility
                // from the journal when that reminder or another message activates the entity.
                _retryWakeWriteFailed = true;
                Passivate();
            }
            StopIfRequested();
        });
    }

    private static WorkGiveUpReason GiveUpReason(WorkStage stage) => stage switch
    {
        WorkStage.Skipped => WorkGiveUpReason.GuardRejected,
        WorkStage.Expired => WorkGiveUpReason.DeadlineExpired,
        WorkStage.GaveUp => WorkGiveUpReason.RetriesExhausted,
        WorkStage.OutcomeUnknown => WorkGiveUpReason.OutcomeUnknown,
        _ => throw new InvalidOperationException($"Work stage {stage} does not give up."),
    };

    // A retry whose wait crosses the cutoff wakes for expiry. Waking at the cutoff
    // itself would permit that try before the policy's wait ends.
    private (DateTimeOffset At, bool IsTry) RetryWakeAt(IStoredWork work, DateTimeOffset due) =>
        Registration(work)?.Deadline?.Invoke(EffectOf(work)) is { } deadline && deadline < due
            ? (deadline.ToUniversalTime().AddTicks(1), false)
            : (due, true);

    private void ObserveWork(long sequence, IStoredWork work, WorkStage stage, int attempt, DateTimeOffset? nextAttemptAt = null)
    {
        if (_observers.Length == 0) return;
        var observed = new WorkObserved(EntityType, _entityId, WorkIdText(sequence), work, stage, attempt,
            _timeProvider.Now, work.Options.Headers ?? ImmutableDictionary<string, string>.Empty)
        {
            NextAttemptAt = nextAttemptAt,
        };
        foreach (var observer in _observers)
        {
            try
            {
                observer.WorkMoved(in observed);
            }
            catch (Exception error)
            {
                LogObserverFailure(observer, error);
            }
        }
    }

    private sealed record ContinueWork(CancellationToken Incarnation, long Sequence, int Attempt, WorkStage Stage,
        object? Answer, DateTimeOffset At,
        object? Mapped = null, TimeSpan? NextDelay = null, string? Error = null)
        : INoSerializationVerificationNeeded;
}
