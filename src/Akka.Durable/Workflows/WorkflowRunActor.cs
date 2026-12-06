using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using Akka.Actor;
using Akka.Event;
using Akka.Hosting;
using Akka.Persistence;
using Akka.Reminders;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable;

internal sealed partial class WorkflowRunActor<TInput, TSignal, TOutcome> : ReceivePersistentActor, IWorkflowJournal
    where TInput : notnull where TSignal : notnull where TOutcome : notnull
{
    private readonly WorkflowId _id;
    private readonly WorkflowType<TInput, TSignal, TOutcome> _type;
    private readonly EntityOptions _options;
    private readonly IServiceProvider _services;
    private readonly ITimeProvider _time;
    private readonly Func<Type, bool>? _requiresCallPayloadBinding;
    private readonly ILoggingAdapter _log = Context.GetLogger();
    private readonly CancellationTokenSource _lifetime = new();
    private readonly HeaderPropagation _headers;
    private readonly IDurableObserver[] _observers;
    private readonly SortedDictionary<int, StoredWorkflowStep> _steps = [];
    private readonly HashSet<string> _signalIds = new(StringComparer.Ordinal);
    private readonly Queue<(RunSignalHeld Entry, long Order)> _signals = new();
    private readonly HashSet<IActorRef> _subscribers = [];
    private long _inboxOrder;
    private RunStarted? _started;
    private RunFinished? _finished;
    private WorkflowOperation? _current;
    private Exception? _parked;
    private RunAttempt? _attempt;
    private RunAttemptFailed? _lastFailure;
    private RunWake? _wake;
    private bool _inFlight;
    private IReminderClient? _reminders;
    private AsyncServiceScope? _scope;
    private WorkflowBase<TInput, TSignal, TOutcome>? _workflow;

    public WorkflowRunActor(WorkflowId id, WorkflowType<TInput, TSignal, TOutcome> type, EntityOptions options,
        IServiceProvider services, Func<Type, bool>? requiresCallPayloadBinding = null)
    {
        (_id, _type, _options, _services) = (id, type, options, services);
        _requiresCallPayloadBinding = requiresCallPayloadBinding;
        _headers = services.GetService<HeaderPropagation>() ?? HeaderPropagation.None;
        _observers = services.GetServices<IDurableObserver>().ToArray();
        _time = Context.System.Scheduler;
        PersistenceId = options.PersistenceIdFactory == EntityOptions.DefaultPersistenceIdFactory
            ? $"workflow/{Uri.EscapeDataString(type.Name.Value)}/{Uri.EscapeDataString(id.Value)}"
            : options.PersistenceIdFactory(new EntityId(id.Value), new EntityTypeName(type.Name.Value));
        if (options.JournalPluginId is not null) JournalPluginId = options.JournalPluginId;

        Recover<IDurableJournalRecord>(Apply);
        Recover<RecoveryCompleted>(_ => Advance());
        RecoverAny(record => throw new InvalidOperationException($"Unexpected record {record.GetType()} in {PersistenceId}."));
        Command<Carried>(carried => ReceiveWire(carried.Command, carried.Headers));
        Command<RunStart>(start => Start(start, null));
        Command<RunSignal>(AcceptSignal);
        Command<RunChildFinished>(AcceptChildOutcome);
        Command<ChildDeliveryResult>(SettleChildDelivery);
        Command<InspectRun>(_ => Sender.Tell(Inspect()));
        Command<SubscribeToState>(_ => Subscribe(Sender));
        Command<Terminated>(terminated => _subscribers.Remove(terminated.ActorRef));
        Command<ReminderEnvelope>(Wake);
        Command<AttemptResult>(Settle);
        Command<StopEntity>(_ => Context.Stop(Self));
    }

    public override string PersistenceId { get; }
    private DateTimeOffset Now => _time.Now;

    private void ReceiveWire(object message, ImmutableDictionary<string, string> headers)
    {
        switch (message)
        {
            case RunStart start:
                Start(start, headers);
                break;
            case RunSignal signal:
                AcceptSignal(signal);
                break;
            case RunChildFinished outcome:
                AcceptChildOutcome(outcome);
                break;
            case InspectRun:
                Sender.Tell(Inspect());
                break;
            default:
                Unhandled(message);
                break;
        }
    }

    private void Start(RunStart start, ImmutableDictionary<string, string>? headers)
    {
        var sender = Sender;
        if (WorkValues.Decode(start.Input) is not TInput input || input is IUnion { Value: null })
        {
            ReplyFailure(sender, new ArgumentException($"Workflow {_type.Name.Value} requires a valid {typeof(TInput)} input."));
            return;
        }
        if (_parked is not null)
        {
            ReplyFailure(sender, _parked);
            return;
        }
        if (_started is not null)
        {
            if (_started.Parent != start.Parent)
            {
                ReplyFailure(sender, new InvalidOperationException($"Workflow {PersistenceId} already has a different parent."));
                return;
            }
            sender.Tell(new RunStartReply(false, _finished));
            return;
        }

        try
        {
            // Validate the first step and activate dependencies before recording acceptance.
            if (Project(input).Operation is { } operation) ValidateRequest(operation);
        }
        catch (Exception error)
        {
            ReplyFailure(sender, error);
            return;
        }

        Append(new RunStarted(start.Input, headers, start.Parent), () => Advance(error =>
        {
            if (error is null) sender.Tell(new RunStartReply(true, _finished));
            else ReplyFailure(sender, error);
        }));
    }

    private void AcceptSignal(RunSignal signal)
    {
        var sender = Sender;
        if (string.IsNullOrWhiteSpace(signal.Id) || WorkValues.Decode(signal.Signal) is not TSignal payload ||
            payload is IUnion { Value: null })
        {
            ReplyFailure(sender, new ArgumentException($"Workflow {_type.Name.Value} requires a signal ID and a valid {typeof(TSignal)} signal."));
            return;
        }
        if (_started is null)
        {
            sender.Tell(new RunSignalReply(WorkflowSignalStatus.NotStarted));
            return;
        }
        if (_signalIds.Contains(signal.Id))
        {
            if (_parked is null) sender.Tell(new RunSignalReply(WorkflowSignalStatus.Duplicate));
            else ReplyFailure(sender, _parked);
            return;
        }
        if (_finished is not null)
        {
            sender.Tell(new RunSignalReply(WorkflowSignalStatus.Closed));
            return;
        }
        if (_parked is not null)
        {
            ReplyFailure(sender, _parked);
            return;
        }

        Append(new RunSignalHeld(signal.Id, signal.Signal), () => Advance(error =>
        {
            if (error is null) sender.Tell(new RunSignalReply(WorkflowSignalStatus.Accepted));
            else ReplyFailure(sender, error);
        }));
    }

    private void Advance(Action<Exception?>? reply = null, RunWake? fired = null)
    {
        if (_finished is not null && _parked is null)
        {
            FlushChildOutcome(reply, fired);
            return;
        }
        if (_started is null || _parked is not null || _inFlight)
        {
            reply?.Invoke(_parked);
            return;
        }

        try
        {
            var (operation, outcome) = Project((TInput)WorkValues.Decode(_started.Input)!);
            _current = operation;
            if (operation is null)
            {
                Finish(outcome!, reply);
                return;
            }
            if (_attempt is { } attempt && (attempt.Step != operation.Step || attempt.Key != operation.Key))
                throw new WorkflowReplayException(attempt.Step, attempt.Key, operation.Key);
            ValidateRequest(operation);

            switch (operation.Key.Kind)
            {
                case "Now":
                    Answer(operation, WorkflowAnswerKind.Value, Now, reply);
                    break;
                case "Wait":
                case "WaitUntil":
                case "WaitChildUntil":
                    Wait(operation, reply, fired);
                    break;
                case "Child":
                case "WhenAll":
                    Join(operation, reply);
                    break;
                default:
                    RunWork(operation, reply, fired);
                    break;
            }
        }
        catch (Exception error)
        {
            Park(error, reply);
        }
    }

    private (WorkflowOperation? Operation, TOutcome? Outcome) Project(TInput input)
    {
        if (_workflow is null)
        {
            _scope ??= _services.CreateAsyncScope();
            _workflow = _type.Activate(_scope.Value.ServiceProvider);
        }
        var replay = new WorkflowReplay(this);
        var context = new WorkflowContext<TSignal>(_id, _type.Name, PersistenceId, replay);
        if (_workflow.Replay(input, context, out var outcome))
        {
            if (_attempt is { } pending)
                throw new WorkflowReplayException(pending.Step, pending.Key, null);
            if (outcome is null or IUnion { Value: null })
                throw new InvalidOperationException($"Workflow {_type.Name.Value} must return a valid {typeof(TOutcome)} outcome.");
            Encode(outcome);
            return (null, outcome);
        }

        return (replay.Pending!, default);
    }

    private void ValidateRequest(WorkflowOperation operation)
    {
        switch (operation.Request)
        {
            case WorkflowCallRequest call:
                if (!_services.GetRequiredService<IServiceProviderIsService>().IsService(call.Call.ServiceType))
                    throw new InvalidOperationException($"Workflow call '{call.Stored.Operation}' needs service " +
                        $"{call.Call.ServiceType}. Register it with dependency injection.");
                if (_requiresCallPayloadBinding is not null)
                {
                    if (call.AnswerType is { } answerType) ValidateCallPayload(answerType);
                    foreach (var argument in call.Stored.BusinessArguments)
                        if (argument is not null) ValidateCallPayload(argument.GetType());
                }
                break;
            case AskRequest ask:
                WorkTargetRoute.Get(Context.System, workflow: false, ask.Type.Value);
                break;
            case StartChild child:
                ValidateChild(child);
                break;
        }
    }

    private void ValidateCallPayload(Type type)
    {
        if (_requiresCallPayloadBinding!(type)
            && !DurableEntityHostingExtensions.HasOwnSerializer(Context.System.Serialization, type))
            throw new InvalidOperationException($"Workflow {PersistenceId} cannot store call payload [{type}]. " +
                "Register a serializer binding for this type.");
    }

    private void Wait(WorkflowOperation operation, Action<Exception?>? reply, RunWake? fired)
    {
        var hasSignal = _signals.TryPeek(out var signal);
        if (operation.Request is WorkflowWait { Child: { } child } &&
            _childInbox.TryGetValue(child.Id, out var outcome) && (!hasSignal || outcome.Order < signal.Order))
        {
            AnswerChild(operation, outcome.Outcome, reply);
            return;
        }
        if (operation.Request is WorkflowWait { Child: { } candidate } && !_childInbox.ContainsKey(candidate.Id))
            EnsureUnconsumed(candidate);
        if (hasSignal)
        {
            Answer(operation, WorkflowAnswerKind.Signal, WorkValues.Decode(signal.Entry.Signal), reply, signal.Entry.Id);
            return;
        }
        if (operation.Request is not WorkflowWait wait)
        {
            reply?.Invoke(null);
            return;
        }
        if (wait.Until <= Now || (fired is { } wake && wake.Step == operation.Step && wake.At == wait.Until))
        {
            Answer(operation, WorkflowAnswerKind.Deadline, null, reply, at: wait.Until);
            return;
        }
        Schedule(operation.Step, wait.Until, () => reply?.Invoke(null), reply);
    }

    private void Answer(WorkflowOperation operation, WorkflowAnswerKind kind, object? result, Action<Exception?>? reply,
        string? signalId = null, DateTimeOffset? at = null, ImmutableArray<string> children = default, int? attempts = null)
    {
        // A recovered attempt or timed wait may still have a stored wake that this actor never scheduled.
        var hasWake = _wake?.Step == operation.Step || _attempt?.Step == operation.Step || operation.Request is WorkflowWait;
        Append(new StoredWorkflowStep(operation.Step, operation.Key, kind, Encode(result), signalId, at ?? Now, children, attempts),
            () => Advance(reply), hasWake ? operation.Step : null);
    }

    private void RunWork(WorkflowOperation operation, Action<Exception?>? reply, RunWake? fired)
    {
        var policy = operation.Request is WorkflowCallRequest call ? call.Stored.Options.Policy : Retry.Default;
        var number = _attempt?.Number ?? 1;
        if (_lastFailure is { } failed && failed.Number == number)
        {
            if (!policy.Allows(number + 1))
            {
                Answer(operation, WorkflowAnswerKind.GaveUp, failed.Error, reply, at: failed.At, attempts: number);
                return;
            }
            var due = failed.At + policy.WaitAfter(number);
            if (due > Now && (fired is null || fired.Step != operation.Step || fired.At < due))
            {
                Schedule(operation.Step, due, () => reply?.Invoke(null), reply);
                return;
            }
            number++;
        }
        else if (_attempt is not null && !policy.Allows(number + 1))
        {
            // The final attempt was started, but recovery has no committed answer for it.
            var error = _lastFailure?.Error ?? $"Attempt {number} was interrupted before its answer was committed.";
            Answer(operation, WorkflowAnswerKind.GaveUp, error, reply, attempts: number);
            return;
        }

        // An unanswered attempt with room left in the policy can be redelivered under the same identity.
        // First store a wake so a stopped host can reactivate this run even without an application read.
        var attempt = new RunAttempt(operation.Step, operation.Key, number, Now);
        Schedule(operation.Step, attempt.At + _options.WorkTimeout + policy.WaitAfter(number),
            () => Append(attempt, () =>
            {
                Dispatch(operation, attempt);
                reply?.Invoke(null);
            }), reply);
    }

    private void Dispatch(WorkflowOperation operation, RunAttempt attempt)
    {
        _inFlight = true;
        var system = Context.System;
        var delivery = new WorkDelivery($"{PersistenceId}/{operation.Step}", attempt.Number);
        var headers = _started!.Headers;
        Task.Run(() => Send(operation, system, delivery, headers)).PipeTo(Self, Self,
            answer => new AttemptResult(attempt, answer, null), error => new AttemptResult(attempt, null, error));
    }

    private async Task<object?> Send(WorkflowOperation operation, ActorSystem system, WorkDelivery delivery,
        ImmutableDictionary<string, string>? headers)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(_lifetime.Token);
        timeout.CancelAfter(_options.WorkTimeout);
        using var restored = _headers.Restore(headers, _log);
        var cancellation = timeout.Token;
        switch (operation.Request)
        {
            case WorkflowCallRequest call:
                return await Invoke(call, delivery, cancellation).WaitAsync(cancellation).ConfigureAwait(false);
            case AskRequest ask:
                var route = WorkTargetRoute.Get(system, workflow: false, ask.Type.Value);
                var reply = await route.Ask(ask.Id.Value, new RunEntityAsk(delivery.Id, ask.Command), headers, cancellation)
                    .ConfigureAwait(false);
                if (!ask.ReplyType.IsInstanceOfType(reply) || reply is IUnion { Value: null })
                    throw new InvalidOperationException($"Entity {ask.Type.Value} replied with {reply.GetType()} instead of {ask.ReplyType}.");
                return reply;
            case StartChild child:
                return await SendChildStart(child, operation.Step, system, headers, cancellation).ConfigureAwait(false);
            case SignalChild signal:
                var signaled = await WorkTargetRoute.Get(system, workflow: true, signal.Address.Type)
                    .Ask(signal.Address.Id, new RunSignal(delivery.Id, WorkValues.Encode(signal.Signal)!), headers, cancellation)
                    .ConfigureAwait(false);
                return (int)((RunSignalReply)signaled).Status;
            default:
                throw new InvalidOperationException($"Unknown workflow operation {operation.Key}.");
        }
    }

    private async Task<object?> Invoke(WorkflowCallRequest call, WorkDelivery delivery, CancellationToken cancellation)
    {
        await using var scope = _services.CreateAsyncScope();
        return await WorkRuntime.Call(call.Stored, call.Call.Method, call.Call.ServiceType, scope.ServiceProvider, delivery,
            cancellation).ConfigureAwait(false);
    }

    private void Settle(AttemptResult result)
    {
        if (!_inFlight || !ReferenceEquals(_attempt, result.Attempt) || _current is not { } operation) return;
        _inFlight = false;
        if (result.Error is { } error)
        {
            _log.Warning("Workflow {0} step {1} attempt {2} failed. {3} {4}", PersistenceId, operation.Step,
                result.Attempt.Number, operation.Description, error.Message);
            Append(new RunAttemptFailed(operation.Step, result.Attempt.Number, Now, error.Message), () => Advance());
            return;
        }
        try
        {
            Answer(operation, WorkflowAnswerKind.Value, result.Answer, null);
        }
        catch (Exception invalidAnswer)
        {
            Park(invalidAnswer, null);
        }
    }

    private IReminderClient Reminders => _reminders ??= ActorRegistry.For(Context.System).TryGet<ReminderSchedulerProxy>(out _)
        ? Context.ReminderClient().CreateClient(_type.Name.Value, _id.Value)
        : throw new InvalidOperationException($"Workflow {PersistenceId} needs Akka.Reminders. " +
            "Configure WithLocalReminders or WithReminders on the host.");

    private void Schedule(int step, DateTimeOffset when, Action ready, Action<Exception?>? reply)
    {
        var wake = new RunWake(step, when);
        if ((step == 0 ? _outcomeWake : _wake) == wake)
        {
            ready();
            return;
        }
        PersistAll(Array.Empty<object>(), _ => { }, onCompleteAsync: async () =>
        {
            try
            {
                var result = await Reminders.ScheduleSingleReminderAsync(WakeKey(step), when, wake, ct: _lifetime.Token);
                if (result.ResponseCode != ReminderScheduleResponseCode.Success)
                    throw new InvalidOperationException($"Unable to store reminder for {PersistenceId} step {step}. " +
                        $"{result.ResponseCode} {result.Message}");
                if (step == 0) _outcomeWake = wake;
                else _wake = wake;
                ready();
                PublishStatus();
            }
            catch (Exception error) when (!_lifetime.IsCancellationRequested)
            {
                Park(error, reply);
            }
        });
    }

    private static ReminderKey WakeKey(int step) => new($"durable-run-{step}");

    private async Task RemoveWakeAsync(int step)
    {
        if (step == 0) _outcomeWake = null;
        else _wake = null;

        try
        {
            var cancelled = await Reminders.CancelReminderAsync(WakeKey(step), _lifetime.Token);
            if (cancelled.ResponseCode is not (ReminderCancelResponseCode.Success or ReminderCancelResponseCode.NotFound))
                _log.Warning("Could not remove the wake of workflow {0} step {1}. {2} {3}",
                    PersistenceId, step, cancelled.ResponseCode, cancelled.Message);
        }
        catch (Exception error) when (!_lifetime.IsCancellationRequested)
        {
            _log.Warning(error, "Could not remove the wake of workflow {0} step {1}", PersistenceId, step);
        }
    }

    private void Wake(ReminderEnvelope envelope)
    {
        if (envelope.Message is not RunWake wake || envelope.Key != WakeKey(wake.Step) || envelope.DueTimeUtc != wake.At)
        {
            SettleReminder(envelope, new InvalidOperationException("Invalid workflow wake."));
            return;
        }
        if (wake.Step == 0 ? _outcomeAcknowledged : _steps.ContainsKey(wake.Step))
        {
            SettleReminder(envelope, null);
            return;
        }
        if (_wake == wake) _wake = null;
        if (_outcomeWake == wake) _outcomeWake = null;
        Advance(error => SettleReminder(envelope, error), wake);
    }

    private void SettleReminder(ReminderEnvelope envelope, Exception? error)
    {
        PersistAll(Array.Empty<object>(), _ => { }, onCompleteAsync: async () =>
        {
            try
            {
                if (error is not null)
                {
                    await Reminders.NackAsync(envelope, error.Message, _lifetime.Token);
                    return;
                }
                var ack = await Reminders.AckAsync(envelope, _lifetime.Token);
                if (ack.ResponseCode is not (ReminderAckResponseCode.Success or ReminderAckResponseCode.NotFound))
                    _log.Warning("Could not settle reminder {0} of workflow {1}. {2}", envelope.Key, PersistenceId, ack.ResponseCode);
            }
            catch (Exception failure) when (!_lifetime.IsCancellationRequested)
            {
                _log.Warning(failure, "Could not settle reminder {0} of workflow {1}", envelope.Key, PersistenceId);
            }
        });
    }

    private RunInspection Inspect() => new(
        _parked is not null ? WorkflowRunState.Parked : _finished is not null ? WorkflowRunState.Finished :
        _started is not null ? WorkflowRunState.Running : WorkflowRunState.NotStarted,
        _finished, _finished is null ? (_parked as WorkflowReplayException)?.Step ?? _current?.Step : null,
        (_parked as WorkflowReplayException)?.Current ?? _current?.Key,
        _parked is not null ? null : _finished is null ? _wake?.At : _outcomeAcknowledged ? null : _outcomeWake?.At,
        _current?.Description, _parked?.Message, [.. _steps.Values]);

    private void Park(Exception error, Action<Exception?>? reply)
    {
        _parked = error;
        PublishStatus();
        _log.Error(error, "Workflow {0} parked at step {1}", PersistenceId, (error as WorkflowReplayException)?.Step ?? _current?.Step);
        reply?.Invoke(error);
    }

    private void ReplyFailure(IActorRef sender, Exception error) => sender.Tell(new Status.Failure(error));

    private object? Encode(object? value)
    {
        var encoded = WorkValues.Encode(value);
        if (encoded is not null && !DurableEntityHostingExtensions.HasOwnSerializer(Context.System.Serialization, encoded.GetType()))
            throw new InvalidOperationException($"Workflow {PersistenceId} cannot store {value!.GetType()}. Register its serializer.");
        return encoded;
    }

    StoredWorkflowStep? IWorkflowJournal.Read(int step) => _steps.GetValueOrDefault(step);
    void IWorkflowJournal.Append(IDurableJournalRecord record, Action committed) => Append(record, committed);

    private void Append(IDurableJournalRecord record, Action committed, int? settledWake = null) => Persist(record, saved =>
    {
        Apply(saved);
        ObserveEvent(saved);

        void Complete()
        {
            committed();
            PublishStatus();
        }

        if (settledWake is { } step && ActorRegistry.For(Context.System).TryGet<ReminderSchedulerProxy>(out _))
        {
            // Stash commands until cleanup finishes, before advancing or publishing the settled state.
            PersistAll(Array.Empty<object>(), _ => { }, onCompleteAsync: async () =>
            {
                await RemoveWakeAsync(step);
                Complete();
            });
        }
        else Complete();
    });

    private void ObserveEvent(IDurableJournalRecord record)
    {
        if (_observers.Length == 0) return;
        var (cause, command) = record switch
        {
            RunStarted start => (new EventCause(CauseKind.Command, null), WorkValues.Decode(start.Input)),
            RunSignalHeld signal => (new EventCause(CauseKind.Command, signal.Id), WorkValues.Decode(signal.Signal)),
            StoredWorkflowStep { AnswerKind: WorkflowAnswerKind.Deadline } deadline =>
                (new EventCause(CauseKind.Timer, WakeKey(deadline.Step).Name), null),
            StoredWorkflowStep step => (new EventCause(CauseKind.WorkAnswer, $"{PersistenceId}/{step.Step}"), null),
            _ => (new EventCause(CauseKind.WorkAnswer, null), null),
        };
        if (command is IUnion union) command = union.Value;
        var saved = new EventSaved(new EntityTypeName(_type.Name.Value), new EntityId(_id.Value), LastSequenceNr,
            record, command, cause, Now, _started?.Headers ?? ImmutableDictionary<string, string>.Empty);
        foreach (var observer in _observers)
        {
            try
            {
                observer.EventSaved(in saved);
            }
            catch (Exception error)
            {
                _log.Warning(error, "Workflow observer {0} threw while reading {1}", observer.GetType().Name, PersistenceId);
            }
        }
    }

    private void Subscribe(IActorRef subscriber)
    {
        if (_subscribers.Add(subscriber)) Context.Watch(subscriber);
        subscriber.Tell(new EntityStateReply(Inspect(), LastSequenceNr));
    }

    private void PublishStatus()
    {
        if (_subscribers.Count == 0) return;
        var snapshot = new EntityStateReply(Inspect(), LastSequenceNr);
        foreach (var subscriber in _subscribers) subscriber.Tell(snapshot);
    }

    private void Apply(IDurableJournalRecord record)
    {
        switch (record)
        {
            case RunStarted start:
                _started = start;
                break;
            case RunSignalHeld signal:
                _signalIds.Add(signal.Id);
                _signals.Enqueue((signal, ++_inboxOrder));
                break;
            case RunChildFinished child:
                _childInbox.Add(child.Id, (child, ++_inboxOrder));
                _receivedChildren.Add(child.Id);
                break;
            case RunChildAck:
                _outcomeAcknowledged = true;
                break;
            case StoredWorkflowStep step:
                if (step.Step != _steps.Count + 1)
                    throw new InvalidOperationException($"Workflow {PersistenceId} recorded step {step.Step} after step {_steps.Count}.");
                _steps.Add(step.Step, step);
                if (step.SignalId is not null && (!_signals.TryDequeue(out var consumed) || consumed.Entry.Id != step.SignalId))
                    throw new InvalidOperationException($"Workflow {PersistenceId} step {step.Step} does not match the next signal.");
                if (!step.Children.IsDefaultOrEmpty)
                    foreach (var childId in step.Children) _childInbox.Remove(childId);
                if (_attempt?.Step == step.Step)
                {
                    _attempt = null;
                    _lastFailure = null;
                }
                break;
            case RunFinished finish:
                _finished = finish;
                break;
            case RunAttempt attempt:
                _attempt = attempt;
                break;
            case RunAttemptFailed failed:
                _lastFailure = failed;
                break;
            default:
                throw new InvalidOperationException($"Unexpected workflow record {record.GetType()} in {PersistenceId}.");
        }
    }

    protected override void PostStop()
    {
        _lifetime.Cancel();
        _lifetime.Dispose();
        if (_scope is { } scope) _ = WorkflowHosting.DisposeScope(scope, _workflow, _log);
        base.PostStop();
    }

    private sealed record AttemptResult(RunAttempt Attempt, object? Answer, Exception? Error) : INoSerializationVerificationNeeded;
}
