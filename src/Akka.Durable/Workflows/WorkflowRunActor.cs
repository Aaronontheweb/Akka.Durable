using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using Akka.Actor;
using Akka.Event;
using Akka.Hosting;
using Akka.Persistence;
using Akka.Reminders;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable;

internal sealed partial class WorkflowRunActor<TInput, TSignal, TOutcome> : DurablePersistentActor, IWorkflowJournal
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
    private readonly Dictionary<int, RunStepChange> _acceptedKeys = [];
    private readonly Dictionary<int, RunStepChange> _stoppedCalls = [];
    private readonly Dictionary<int, WorkProgress> _work = [];
    private readonly Dictionary<ReminderKey, RunWake> _wakes = [];
    private readonly HashSet<string> _signalIds = new(StringComparer.Ordinal);
    private readonly Queue<(RunSignalHeld Entry, long Order)> _signals = new();
    private readonly HashSet<IActorRef> _subscribers = [];
    private long _inboxOrder;
    private RunStarted? _started;
    private RunFinished? _finished;
    private WorkflowOperation? _current;
    private Exception? _parked;
    private WorkflowOperation? _displayOperation;
    private bool _restoreDeadline;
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
        Recover<RecoveryCompleted>(_ =>
        {
            _restoreDeadline = _started is not null;
            Advance();
        });
        RecoverAny(record => ParkUnknown(NextRecordedStep, null, $"record {record.GetType()}"));
        Command<Carried>(carried => ReceiveWire(carried.Command, carried.Headers));
        Command<RunStart>(start => Start(start, null));
        Command<RunSignal>(AcceptSignal);
        Command<RunChildFinished>(AcceptChildOutcome);
        Command<ChildDeliveryResult>(SettleChildDelivery);
        Command<InspectRun>(_ => Sender.Tell(Inspect()));
        Command<CaptureRunHistory>(_ => CaptureHistory());
        Command<AcceptRunStepKey>(AcceptStepKey);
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
            case CaptureRunHistory:
                CaptureHistory();
                break;
            case AcceptRunStepKey accept:
                AcceptStepKey(accept);
                break;
            default:
                Unhandled(message);
                break;
        }
    }

    private void AcceptStepKey(AcceptRunStepKey accept)
    {
        var sender = Sender;
        if (_acceptedKeys.TryGetValue(accept.Step, out var saved) && saved.Key.Matches(accept.Key))
        {
            sender.Tell(saved);
            return;
        }
        if (_parked is not WorkflowReplayException { Recorded: not null, Current: not null } mismatch ||
            mismatch.Step != accept.Step || !mismatch.Current.Matches(accept.Key))
        {
            ReplyFailure(sender, new InvalidOperationException($"Workflow {PersistenceId} has no matching key mismatch at step {accept.Step}. Read its current status before accepting a key."));
            return;
        }

        var change = new RunStepChange(accept.Step, RunStepChange.AcceptKey, mismatch.Current);
        Append(change, () =>
        {
            _parked = null;
            Advance();
            sender.Tell(change);
        });
    }

    private void Start(RunStart start, ImmutableDictionary<string, string>? headers)
    {
        var sender = Sender;
        if (WorkValues.Decode(start.Input) is not TInput input || input is IUnion { Value: null })
        {
            ReplyFailure(sender, new ArgumentException($"Workflow {_type.Name.Value} requires a valid {typeof(TInput)} input."));
            return;
        }
        if (_started is not null)
        {
            if (_started.Parent != start.Parent)
            {
                ReplyFailure(sender, new InvalidOperationException($"Workflow {PersistenceId} already has a different parent."));
                return;
            }
            sender.Tell(new RunStartReply(false, _finished, Parked: _parked is not null));
            return;
        }
        if (_parked is not null)
        {
            ReplyFailure(sender, _parked);
            return;
        }

        try
        {
            // Validate the first step and activate dependencies before recording acceptance.
            ValidateProjection(Project(input).Replay);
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
            sender.Tell(new RunSignalReply(_parked is null ? WorkflowSignalStatus.Duplicate : WorkflowSignalStatus.Parked));
            return;
        }
        if (_finished is not null)
        {
            sender.Tell(new RunSignalReply(WorkflowSignalStatus.Closed));
            return;
        }
        if (_parked is not null)
        {
            Append(new RunSignalHeld(signal.Id, signal.Signal),
                () => sender.Tell(new RunSignalReply(WorkflowSignalStatus.Parked)));
            return;
        }

        Append(new RunSignalHeld(signal.Id, signal.Signal), () => Advance(error =>
        {
            if (error is null) sender.Tell(new RunSignalReply(WorkflowSignalStatus.Accepted));
            else if (error is WorkflowReplayException)
                sender.Tell(new RunSignalReply(WorkflowSignalStatus.Parked));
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
        if (_started is null || _parked is not null)
        {
            reply?.Invoke(_parked);
            return;
        }

        try
        {
            var (replay, outcome) = Project((TInput)WorkValues.Decode(_started.Input)!);
            var operation = _displayOperation = _current = replay.Pending;
            var calls = ValidateProjection(replay);
            _displayOperation = operation?.Request is WorkflowCallWait wait
                ? calls.First(call => call.Step == wait.CallStep)
                : operation;
            if (operation is null)
            {
                Finish(outcome!, reply);
                return;
            }

            // A foreground step may settle immediately. Start or resume background work once the path is blocked.
            void Continue() => ContinueCalls(calls, 0, reply, fired);

            switch (operation.Key.Kind)
            {
                case "Call" when operation.Request is WorkflowCallStop:
                    StopCall(operation, reply);
                    break;
                case "Now":
                    Answer(operation, WorkflowAnswerKind.Value, Now, reply);
                    break;
                case "Wait":
                case "WaitUntil":
                case "WaitChildUntil":
                case "WaitCall":
                    Wait(operation, reply, fired, Continue);
                    break;
                case "Child":
                case "WhenAll":
                    Join(operation, reply, Continue);
                    break;
                default:
                    RunWork(operation, reply, fired, Continue);
                    break;
            }
        }
        catch (Exception error)
        {
            Park(error, reply);
        }
    }

    private void ContinueCalls(WorkflowOperation[] calls, int index, Action<Exception?>? reply, RunWake? fired)
    {
        // In-flight calls need no actor work. Skip them without growing the callback stack.
        while (index < calls.Length && _work.GetValueOrDefault(calls[index].Step)?.Dispatched is not null)
            index++;
        if (index == calls.Length)
        {
            reply?.Invoke(null);
            return;
        }

        var call = calls[index];
        RunWork(call, reply, fired, () => ContinueCalls(calls, index + 1, reply, fired));
    }

    private (WorkflowReplay Replay, TOutcome? Outcome) Project(TInput input)
    {
        if (_workflow is null)
        {
            _scope ??= _services.CreateAsyncScope();
            _workflow = _type.Activate(_scope.Value.ServiceProvider);
        }
        var replay = new WorkflowReplay(this);
        var context = new WorkflowContext<TSignal>(_id, _type.Name, PersistenceId, replay);
        if (!_workflow.Replay(input, context, out var outcome))
            return (replay, default);

        if (outcome is null or IUnion { Value: null })
            throw new InvalidOperationException($"Workflow {_type.Name.Value} must return a valid {typeof(TOutcome)} outcome.");
        Encode(outcome);
        return (replay, outcome);
    }

    private WorkflowOperation[] ValidateProjection(WorkflowReplay replay)
    {
        var calls = replay.ActiveCalls.ToArray();
        var pending = replay.Pending;
        foreach (var progress in _work.Values)
        {
            var attempt = progress.Attempt;
            var operation = pending?.Step == attempt.Step ? pending : calls.FirstOrDefault(call => call.Step == attempt.Step);
            var key = AcceptedKey(attempt.Step, attempt.Key);
            if (!key.Matches(operation?.Key))
                throw new WorkflowReplayException(attempt.Step, key, operation?.Key ?? pending?.Key);
        }

        foreach (var call in calls) ValidateRequest(call);
        if (pending is not null) ValidateRequest(pending);
        return calls;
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

    private void Wait(WorkflowOperation operation, Action<Exception?>? reply, RunWake? fired, Action ready)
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

        var deadline = Deadline(operation);
        if (deadline is null)
            ready();
        else
            WaitForDeadline(operation, deadline, fired, ready, reply);
    }

    private static RunWake? Deadline(WorkflowOperation operation) => operation.Request switch
    {
        WorkflowWait wait => new RunWake(operation.Step, wait.Until),
        WorkflowCallWait { Until: { } until } wait => new RunWake(operation.Step, until, CallStep: wait.CallStep),
        _ => null,
    };

    private void WaitForDeadline(WorkflowOperation operation, RunWake deadline, RunWake? fired,
        Action ready, Action<Exception?>? reply)
    {
        var key = WakeKey(deadline);

        void WaitAt(RunWake wake)
        {
            if (wake.At <= Now || fired == wake)
                Answer(operation, WorkflowAnswerKind.Deadline, null, reply, at: wake.At);
            else
                Schedule(wake, ready, reply);
        }

        if (_wakes.TryGetValue(key, out var known))
        {
            WaitAt(known);
            return;
        }
        if (!_restoreDeadline || !HasReminders)
        {
            WaitAt(deadline);
            return;
        }

        // Look up a surviving deadline before applying a changed expression on recovery.
        WithReminders(async () =>
        {
            var reminders = await Reminders.ListRemindersAsync(_lifetime.Token);
            var stored = reminders.Reminders.FirstOrDefault(reminder => reminder.Key == key);
            _restoreDeadline = false;
            var wake = stored is null ? deadline : deadline with { At = stored.When };
            if (stored is not null) _wakes[key] = wake;
            WaitAt(wake);
            PublishStatus();
        }, reply);
    }

    private void Answer(WorkflowOperation operation, WorkflowAnswerKind kind, object? result, Action<Exception?>? reply,
        string? signalId = null, DateTimeOffset? at = null, ImmutableArray<string> children = default, int? attempts = null)
    {
        var key = WakeKey(operation.Step);
        var deadline = Deadline(operation);
        var wake = deadline is not null ? WakeKey(deadline)
            : _wakes.ContainsKey(key) || _work.ContainsKey(operation.Step) ? key : (ReminderKey?)null;
        var step = new StoredWorkflowStep(operation.Step, operation.Key, kind, Encode(result), signalId, at ?? Now, children, attempts);

        // A call answer takes no wait step. Remove its pending wait deadline before that step number can be reused.
        if (_current is { Request: WorkflowCallWait { CallStep: var callStep } } wait &&
            operation.Step == callStep && Deadline(wait) is { } waitingDeadline && HasReminders)
        {
            WithReminders(async () =>
            {
                await RemoveWakeAsync(WakeKey(waitingDeadline), required: true);
                Append(step, () => Advance(reply), wake);
            }, reply);
            return;
        }

        Append(step, () => Advance(reply), wake);
    }

    private void StopCall(WorkflowOperation operation, Action<Exception?>? reply)
    {
        void RecordStop() => Append(new RunStepChange(operation.Step, RunStepChange.StopCall, operation.Key), () => Advance(reply));
        if (!HasReminders && !_work.ContainsKey(operation.Step))
        {
            RecordStop();
            return;
        }

        WithReminders(async () =>
        {
            await RemoveWakeAsync(WakeKey(operation.Step), required: true);
            RecordStop();
        }, reply);
    }

    private void RunWork(WorkflowOperation operation, Action<Exception?>? reply, RunWake? fired, Action ready)
    {
        var progress = _work.GetValueOrDefault(operation.Step);
        if (progress?.Dispatched is not null)
        {
            ready();
            return;
        }

        var policy = operation.Request is WorkflowCallRequest call ? call.Stored.Options.Policy : Retry.Default;
        var number = progress?.Attempt.Number ?? 1;
        if (progress?.Failure is { } failed && failed.Number == number)
        {
            if (!policy.Allows(number + 1))
            {
                Answer(operation, WorkflowAnswerKind.GaveUp, failed.Error, reply, at: failed.At, attempts: number);
                return;
            }
            var due = failed.At + policy.WaitAfter(number);
            if (due > Now && (fired is null || fired.CallStep is not null || fired.Step != operation.Step || fired.At < due))
            {
                Schedule(operation.Step, due, ready, reply);
                return;
            }
            number++;
        }
        else if (progress is not null && !policy.Allows(number + 1))
        {
            // The final attempt was started, but recovery has no committed answer for it.
            var error = progress.Failure?.Error ?? $"Attempt {number} was interrupted before its answer was committed.";
            Answer(operation, WorkflowAnswerKind.GaveUp, error, reply, attempts: number);
            return;
        }

        // Store a wake before dispatch so the host can reactivate the run without an application read.
        var attempt = new RunAttempt(operation.Step, operation.Key, number, Now);
        Schedule(operation.Step, attempt.At + _options.WorkTimeout + policy.WaitAfter(number),
            () => Append(attempt, () =>
            {
                Dispatch(operation, attempt);
                ready();
            }), reply);
    }

    private void Dispatch(WorkflowOperation operation, RunAttempt attempt)
    {
        _work[operation.Step].Dispatched = operation;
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
        return await WorkflowCallRuntime.Call(call.Stored, call.Call.Method, call.Call.ServiceType, scope.ServiceProvider, delivery,
            cancellation).ConfigureAwait(false);
    }

    private void Settle(AttemptResult result)
    {
        if (_parked is not null || !_work.TryGetValue(result.Attempt.Step, out var progress) ||
            !ReferenceEquals(progress.Attempt, result.Attempt) || progress.Dispatched is not { } operation)
            return;
        progress.Dispatched = null;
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

    private bool HasReminders => ActorRegistry.For(Context.System).TryGet<ReminderSchedulerProxy>(out _);

    private IReminderClient Reminders => _reminders ??= HasReminders
        ? Context.ReminderClient().CreateClient(_type.Name.Value, _id.Value)
        : throw new InvalidOperationException($"Workflow {PersistenceId} needs Akka.Reminders. " +
            "Configure WithLocalReminders or WithReminders on the host.");

    private void Schedule(int step, DateTimeOffset when, Action ready, Action<Exception?>? reply) =>
        Schedule(new RunWake(step, when), ready, reply);

    private void Schedule(RunWake wake, Action ready, Action<Exception?>? reply)
    {
        var key = WakeKey(wake);
        var existing = wake.Step == 0 ? _outcomeWake : _wakes.GetValueOrDefault(key);
        if (existing == wake)
        {
            ready();
            return;
        }

        WithReminders(async () =>
        {
            var result = await Reminders.ScheduleSingleReminderAsync(key, wake.At, wake, ct: _lifetime.Token);
            if (result.ResponseCode != ReminderScheduleResponseCode.Success)
                throw new InvalidOperationException($"Unable to store reminder for {PersistenceId} step {wake.Step}. " +
                    $"{result.ResponseCode} {result.Message}");
            if (wake.Step == 0) _outcomeWake = wake;
            else _wakes[key] = wake;
            ready();
            PublishStatus();
        }, reply);
    }

    private void WithReminders(Func<Task> work, Action<Exception?>? reply) =>
        RunWhileStashing(async () =>
        {
            try
            {
                await work();
            }
            catch (Exception error) when (!_lifetime.IsCancellationRequested)
            {
                Park(error, reply);
            }
        });

    private static ReminderKey WakeKey(int step) => new($"durable-run-{step}");

    private static ReminderKey WakeKey(RunWake wake) => wake switch
    {
        { CallStep: { } callStep } => new ReminderKey($"durable-run-{wake.Step}-wait-call-{callStep}"),
        { IsCallDeadline: true } => new ReminderKey($"durable-run-{wake.Step}-call-deadline"),
        _ => WakeKey(wake.Step),
    };

    private async Task RemoveWakeAsync(ReminderKey key, bool required = false)
    {
        if (key == WakeKey(0)) _outcomeWake = null;
        else _wakes.Remove(key);

        try
        {
            var cancelled = await Reminders.CancelReminderAsync(key, _lifetime.Token);
            if (cancelled.ResponseCode is not (ReminderCancelResponseCode.Success or ReminderCancelResponseCode.NotFound))
                throw new InvalidOperationException($"Unable to remove reminder {key.Name} for {PersistenceId}. " +
                    $"{cancelled.ResponseCode} {cancelled.Message}");
        }
        catch (Exception error) when (!required && !_lifetime.IsCancellationRequested)
        {
            _log.Warning(error, "Could not remove wake {0} of workflow {1}", key, PersistenceId);
        }
    }

    private void Wake(ReminderEnvelope envelope)
    {
        if (envelope.Message is not RunWake wake || envelope.Key != WakeKey(wake) || envelope.DueTimeUtc != wake.At)
        {
            SettleReminder(envelope, new InvalidOperationException("Invalid workflow wake."));
            return;
        }
        var currentDeadline = _current is not null && Deadline(_current) is { } deadline
            ? WakeKey(deadline) : (ReminderKey?)null;
        if ((wake.Step == 0 ? _outcomeAcknowledged : _steps.ContainsKey(wake.Step) || _stoppedCalls.ContainsKey(wake.Step)) ||
            wake.IsCallDeadline || wake.CallStep is not null && currentDeadline != envelope.Key)
        {
            SettleReminder(envelope, null);
            return;
        }
        if (_wakes.GetValueOrDefault(envelope.Key) == wake && currentDeadline != envelope.Key)
            _wakes.Remove(envelope.Key);
        if (_outcomeWake == wake) _outcomeWake = null;
        Advance(error => SettleReminder(envelope, error), wake);
    }

    private void SettleReminder(ReminderEnvelope envelope, Exception? error)
    {
        RunWhileStashing(async () =>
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

    private void CaptureHistory()
    {
        if (_parked is not null || _started is null)
        {
            ReplyFailure(Sender, _parked ?? new InvalidOperationException($"Workflow {PersistenceId} has not started."));
            return;
        }

        Sender.Tell(new RunHistoryReply(_started.Input, _type.Name.Value, PersistenceId,
            [.. _steps.Values.Select(step => step with { Key = AcceptedKey(step.Step, step.Key) })],
            [.. _stoppedCalls.Values.OrderBy(stop => stop.Step).Select(stop => stop with { Key = AcceptedKey(stop.Step, stop.Key) })],
            [.. _work.Values.Select(progress => progress.Attempt).OrderBy(attempt => attempt.Step)
                .Select(attempt => new RunHistoryPosition(attempt.Step, AcceptedKey(attempt.Step, attempt.Key)))],
            _finished is null && _current is { } pending ? new RunHistoryPosition(pending.Step, pending.Key) : null,
            _finished is not null));
    }

    private RunInspection Inspect() => new(
        _parked is not null ? WorkflowRunState.Parked : _finished is not null ? WorkflowRunState.Finished :
        _started is not null ? WorkflowRunState.Running : WorkflowRunState.NotStarted,
        _finished, _parked is not null || _finished is null ? ParkedStep ?? _displayOperation?.Step : null,
        (_parked as WorkflowReplayException)?.Current ?? (_parked as WorkflowStepException)?.Key ?? _displayOperation?.Key,
        _parked is not null ? null : _finished is null ? NextWake() : _outcomeAcknowledged ? null : _outcomeWake?.At,
        _displayOperation?.Description, _parked?.Message, [.. _steps.Values]);

    private DateTimeOffset? NextWake() => _wakes.Values.Select(wake => (DateTimeOffset?)wake.At).Min();

    private int NextRecordedStep => _steps.Count == 0 ? 1 : _steps.Keys.Last() + 1;

    private int? ParkedStep => (_parked as WorkflowReplayException)?.Step ?? (_parked as WorkflowStepException)?.Step;

    private void Park(Exception error, Action<Exception?>? reply)
    {
        _parked = error;
        PublishStatus();
        _log.Error(error, "Workflow {0} parked at step {1}", PersistenceId, ParkedStep ?? _current?.Step);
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

    private WorkflowStepKey AcceptedKey(int step, WorkflowStepKey original) =>
        _acceptedKeys.GetValueOrDefault(step)?.Key ?? original;

    StoredWorkflowStep? IWorkflowJournal.Read(int step)
    {
        if (!_steps.TryGetValue(step, out var answer)) return null;
        return _acceptedKeys.TryGetValue(step, out var accepted) ? answer with { Key = accepted.Key } : answer;
    }
    RunStepChange? IWorkflowJournal.ReadStop(int step) =>
        _stoppedCalls.TryGetValue(step, out var stop) ? stop with { Key = AcceptedKey(step, stop.Key) } : null;

    (int Step, WorkflowStepKey Key)? IWorkflowJournal.NextRecordedAfter(int step)
    {
        var answer = _steps.Values.FirstOrDefault(answer => answer.Step > step);
        var stop = _stoppedCalls.Values.Where(stop => stop.Step > step).MinBy(stop => stop.Step);
        if (stop is not null && (answer is null || stop.Step < answer.Step))
            return (stop.Step, AcceptedKey(stop.Step, stop.Key));
        return answer is null ? null : (answer.Step, AcceptedKey(answer.Step, answer.Key));
    }

    private void Append(IDurableJournalRecord record, Action committed, ReminderKey? settledWake = null) =>
        Persist(record, saved =>
        {
            Apply(saved);
            ObserveEvent(saved);

            void Complete()
            {
                committed();
                PublishStatus();
            }

            if (settledWake is { } key && HasReminders)
            {
                // Stash commands until cleanup finishes, before advancing or publishing the settled state.
                RunWhileStashing(async () =>
                {
                    await RemoveWakeAsync(key);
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
                (new EventCause(CauseKind.Timer, DeadlineCause(deadline)), null),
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

    private static string DeadlineCause(StoredWorkflowStep step) =>
        step.Key is { Kind: "WaitCall", Target: { } callStep }
            ? $"durable-run-{step.Step}-wait-call-{callStep}" : WakeKey(step.Step).Name;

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
        // Signal IDs remain readable even if an earlier step uses a newer journal format.
        if (record is RunSignalHeld signal)
        {
            if (_signalIds.Add(signal.Id))
                _signals.Enqueue((signal, ++_inboxOrder));
            return;
        }
        if (_parked is WorkflowStepException) return;

        switch (record)
        {
            case RunStarted start:
                _started = start;
                break;
            case RunChildFinished child:
                _childInbox.Add(child.Id, (child, ++_inboxOrder));
                _receivedChildren.Add(child.Id);
                break;
            case RunChildAck:
                _outcomeAcknowledged = true;
                break;
            case StoredWorkflowStep step:
                if (!IsKnownKey(step.Key))
                {
                    ParkUnknown(step.Step, step.Key, $"step kind '{step.Key.Kind}'");
                    return;
                }
                if (!Enum.IsDefined(step.AnswerKind))
                {
                    var name = (int)step.AnswerKind switch
                    {
                        5 => "CallSignal",
                        6 => "CallDeadline",
                        _ => step.AnswerKind.ToString(),
                    };
                    ParkUnknown(step.Step, step.Key, $"answer kind '{name}'");
                    return;
                }
                _steps.Add(step.Step, step);
                if (step.SignalId is not null && (!_signals.TryDequeue(out var consumed) || consumed.Entry.Id != step.SignalId))
                    throw new InvalidOperationException($"Workflow {PersistenceId} step {step.Step} does not match the next signal.");
                if (!step.Children.IsDefaultOrEmpty)
                    foreach (var childId in step.Children) _childInbox.Remove(childId);
                _work.Remove(step.Step);
                break;
            case RunFinished finish:
                _finished = finish;
                break;
            case RunAttempt attempt:
                if (!IsKnownKey(attempt.Key))
                {
                    ParkUnknown(attempt.Step, attempt.Key, $"step kind '{attempt.Key.Kind}'");
                    return;
                }
                var previousFailure = _work.GetValueOrDefault(attempt.Step)?.Failure;
                _work[attempt.Step] = new WorkProgress(attempt) { Failure = previousFailure };
                break;
            case RunAttemptFailed failed:
                _work[failed.Step].Failure = failed;
                break;
            case RunStepChange { Kind: RunStepChange.AcceptKey } change when IsKnownKey(change.Key):
                _acceptedKeys[change.Step] = change;
                break;
            case RunStepChange { Kind: RunStepChange.StopCall, Key.Kind: "Call" } stop:
                _stoppedCalls.Add(stop.Step, stop);
                _work.Remove(stop.Step);
                break;
            case RunStepChange change:
                ParkUnknown(change.Step, change.Key, $"step change '{change.Kind}' for kind '{change.Key.Kind}'");
                break;
            default:
                ParkUnknown(NextRecordedStep, null, $"record {record.GetType()}");
                break;
        }
    }

    private static bool IsKnownKey(WorkflowStepKey key) => key.Kind is
        "Now" or "Wait" or "WaitUntil" or "WaitCall" or "WaitChildUntil" or "Child" or "WhenAll" or "Call" or "Ask" or "Start" or "SignalChild";

    private void ParkUnknown(int step, WorkflowStepKey? key, string kind)
    {
        if (_parked is null)
            Park(new WorkflowStepException(step, key, $"Workflow {PersistenceId} cannot read step {step}: unknown {kind}."), null);
    }

    protected override void PostStop()
    {
        _lifetime.Cancel();
        _lifetime.Dispose();
        if (_scope is { } scope) _ = WorkflowHosting.DisposeScope(scope, _workflow, _log);
        base.PostStop();
    }

    private sealed class WorkProgress(RunAttempt attempt)
    {
        internal RunAttempt Attempt { get; } = attempt;
        internal RunAttemptFailed? Failure { get; set; }
        internal WorkflowOperation? Dispatched { get; set; }
    }

    private sealed record AttemptResult(RunAttempt Attempt, object? Answer, Exception? Error) : INoSerializationVerificationNeeded;
}
