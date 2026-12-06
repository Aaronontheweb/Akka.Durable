using System.Collections.Immutable;
using System.Reflection;
using Akka.Actor;
using Akka.Event;
using Akka.Reminders;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable;

internal sealed partial class EntityActor<TState, TCommand, TEvent>
{
    private readonly Dictionary<long, DateTimeOffset> _workAlerts = [];
    private bool _retryWakeWriteFailed;
    private WorkMethodIndex WorkMethods => WorkMethodIndex.For(Context.System);

    private IStoredWork Issue(WorkItem item, DateTimeOffset now, ImmutableDictionary<string, string>? headers)
    {
        var continuation = item.Continuations;
        if (continuation.StateType is not null && (continuation.StateType != typeof(TState) ||
            continuation.CommandType != typeof(TCommand) || continuation.EventType != typeof(TEvent)))
            throw new InvalidOperationException($"The work of [{EntityType.Value}] must use the entity's own state, command and event types.");

        if (item.Request is CallRequest request)
            EnsureWorkService(request.Call.Operation, request.Call.ServiceType);
        var stored = WorkRuntime.Store(item, now, headers, WorkMethods);
        Validate(stored, recovering: false);
        return stored;
    }

    private void Validate(IStoredWork work, bool recovering)
    {
        var options = work.Options;
        var then = WorkRuntime.Continuation(options.Then, WorkMethods);
        var gaveUp = WorkRuntime.Continuation(options.GaveUp, WorkMethods);
        var guard = WorkRuntime.Continuation(options.Guard, WorkMethods);
        if (options.AttemptLimit > 0 && gaveUp is null)
            throw new InvalidOperationException($"Work '{work.Operation}' has a bounded policy. Supply gaveUp: with a named static method.");

        Type? answer = null;
        switch (work)
        {
            case StoredCall call:
                var (method, serviceType) = WorkRuntime.Operation(call.Method, WorkMethods);
                if (recovering) EnsureWorkService(work.Operation, serviceType);
                var parameters = method.GetParameters();
                if (parameters.Length != call.Arguments.Length)
                    throw new InvalidOperationException($"Stored work '{work.Operation}' has the wrong argument count.");
                for (var i = 0; i < parameters.Length; i++)
                {
                    var argument = call.Arguments[i];
                    var parameter = parameters[i].ParameterType;
                    var valid = argument.Kind switch
                    {
                        (int)StoredArgumentKind.Value => CanPass(parameter, argument.Value),
                        (int)StoredArgumentKind.CancellationToken => parameter == typeof(CancellationToken),
                        (int)StoredArgumentKind.Delivery => parameter == typeof(WorkDelivery),
                        _ => false,
                    };
                    if (!valid)
                        throw new InvalidOperationException($"Stored work '{work.Operation}' has an invalid argument for {parameters[i].Name}.");
                    if (!recovering && argument.Kind == (int)StoredArgumentKind.Value)
                        EnsureWorkValueSerializer(work, argument.Value);
                }
                if (options.HasAnswer)
                    answer = method.ReturnType.GenericTypeArguments.Single();
                break;
            case StoredAsk ask:
                ValidateTarget(ask.EntityType, workflow: false, ask.Command, isInput: false);
                if (!recovering) EnsureWorkSerializer(work, ask.Command);
                if (then is not null)
                {
                    var reply = then.GetParameters().ElementAtOrDefault(1)?.ParameterType;
                    if (reply?.ToString() != ask.ReplyType)
                        throw new InvalidOperationException($"Continuation '{options.Then!.Name}' requires the reply type {ask.ReplyType}.");
                    answer = reply;
                }
                break;
            case StoredSignal signal:
                ValidateTarget(signal.WorkflowType, workflow: true, signal.Signal, isInput: false);
                if (!recovering) EnsureWorkValueSerializer(work, signal.Signal);
                if (options.HasAnswer) answer = typeof(WorkflowSignalStatus);
                break;
            case StoredStart start:
                ValidateTarget(start.WorkflowType, workflow: true, start.Input, isInput: true);
                var workflow = WorkTargetRoute.Get(Context.System, workflow: true, start.WorkflowType);
                if (workflow.IsTemporary)
                    throw new InvalidOperationException($"Durable work cannot start temporary workflow '{start.WorkflowType}'.");
                if (!recovering)
                {
                    EnsureWorkValueSerializer(work, start.Input);
                    workflow.ValidateStart?.Invoke();
                }
                if (options.HasAnswer)
                    answer = workflow.Outcome ?? throw new InvalidOperationException($"Workflow '{start.WorkflowType}' cannot return a durable outcome.");
                break;
        }

        if (!recovering)
            EnsureWorkValueSerializer(work, options.Context);
        ValidateContinuation(options.Then, then, options.Context, answer, guard: false);
        if (options.GiveUpHasReason && gaveUp is null)
            throw new InvalidOperationException($"Work '{work.Operation}' expects a give-up continuation that accepts a reason. Supply gaveUp:.");
        ValidateContinuation(options.GaveUp, gaveUp, options.Context,
            options.GiveUpHasReason ? typeof(WorkGiveUpReason) : null, guard: false);
        ValidateContinuation(options.Guard, guard, options.Context, answer: null, guard: true);
    }

    private void ValidateTarget(string name, bool workflow, object payload, bool isInput)
    {
        var route = WorkTargetRoute.Get(Context.System, workflow, name);
        var type = isInput ? route.Input! : route.Protocol;
        if (!type.IsInstanceOfType(payload) || payload is System.Runtime.CompilerServices.IUnion { Value: null })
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

    private void EnsureWorkService(string operation, Type serviceType)
    {
        var registered = _services.GetService<IServiceProviderIsService>()?.IsService(serviceType)
            ?? IsServiceInScope(serviceType);
        if (!registered)
            throw new InvalidOperationException($"Work '{operation}' requires service {serviceType.FullName}. " +
                $"Register it in the host, for example with services.AddScoped<{serviceType.Name}, YourImplementation>().");
    }

    private bool IsServiceInScope(Type serviceType)
    {
        using var scope = _services.CreateScope();
        return scope.ServiceProvider.GetService(serviceType) is not null;
    }

    private static bool CanPass(Type parameter, object? value) =>
        value is not null ? parameter.IsInstanceOfType(value) : !parameter.IsValueType || Nullable.GetUnderlyingType(parameter) is not null;

    private static void ValidateContinuation(StoredMethod? reference, MethodInfo? method, object? context, Type? answer, bool guard)
    {
        if (method is null)
            return;
        var parameters = method.GetParameters();
        var contextIndex = answer is null ? 1 : 2;
        var required = contextIndex + (guard ? 0 : 1);
        if ((parameters.Length != required && parameters.Length != required + 1) ||
            parameters[0].ParameterType != typeof(TState) ||
            (answer is not null && parameters[1].ParameterType != answer) ||
            (parameters.Length == required + 1 && !CanPass(parameters[contextIndex].ParameterType, context)) ||
            (parameters.Length == required && context is not null) ||
            (!guard && parameters[^1].ParameterType != typeof(DecisionContext<TState, TCommand, TEvent>)) ||
            method.ReturnType != (guard ? typeof(bool) : typeof(Decision<TCommand, TEvent>)))
            throw new InvalidOperationException($"Stored continuation '{reference!.Name}' has an invalid signature for this entity's work.");
    }

    private void Track(IStoredWork work, long sequence) =>
        _pending[sequence] = new PendingWork(sequence, work, 1, work.Options.IssuedAt);

    private void Track(WorkAttemptStarted attempt)
    {
        if (_pending.TryGetValue(attempt.Id, out var pending))
            _pending[attempt.Id] = pending with { Attempt = attempt.Attempt, StartedAt = attempt.At };
    }

    private void StartWork(PendingWork pending, IStoredWork work, IActorRef origin)
    {
        var guard = WorkRuntime.Continuation(work.Options.Guard, WorkMethods);
        if (guard is not null && WorkRuntime.Invoke(guard, null,
                guard.GetParameters().Length == 1 ? [State] : [State, work.Options.Context]) is false)
        {
            FinishWork(pending, work, WorkStage.Skipped, answer: null, origin);
            return;
        }

        if (work.Options.NotAfter is { } deadline && _timeProvider.Now > deadline)
        {
            FinishWork(pending, work, WorkStage.Expired, answer: null, origin);
            return;
        }

        var delivery = new WorkDelivery(WorkIdText(pending.Sequence), pending.Attempt);
        var system = Context.System;
        ObserveWork(pending.Sequence, work, WorkStage.AttemptStarted, pending.Attempt);
        var scope = _services.CreateAsyncScope();
        StartHandler(scope, ct => DeliverWork(system, work, scope.ServiceProvider, delivery, ct),
            work, origin, failed: null, pending.Sequence, pending.Attempt, work.Options.Headers);
    }

    private static async Task<object?> DeliverWork(ActorSystem system, IStoredWork work, IServiceProvider services,
        WorkDelivery delivery, CancellationToken cancellationToken)
    {
        var headers = work.Options.Headers;
        switch (work)
        {
            case StoredCall call:
                return await WorkRuntime.Call(call, WorkMethodIndex.For(system), services, delivery, cancellationToken).ConfigureAwait(false);
            case StoredAsk ask:
                var answer = await WorkTargetRoute.Get(system, workflow: false, ask.EntityType)
                    .Ask(ask.EntityId, ask.Command, headers, cancellationToken).ConfigureAwait(false);
                if (ask.Options.HasAnswer && answer.GetType().ToString() != ask.ReplyType)
                    throw new InvalidOperationException($"Work '{ask.Operation}' expected a {ask.ReplyType} reply, but received {answer.GetType()}.");
                return answer;
            case StoredStart start:
                var target = WorkTargetRoute.Get(system, workflow: true, start.WorkflowType);
                if (target.Outcome is not null)
                {
                    var started = (RunStartReply)await target.Ask(start.WorkflowId,
                        new RunStart(WorkValues.Encode(start.Input)!), headers, cancellationToken).ConfigureAwait(false);
                    if (!start.Options.HasAnswer) return null;
                    return started.Finished is { } finished ? WorkValues.Decode(finished.Outcome) : WorkflowOutcomePending.Instance;
                }
                await target.Ask(start.WorkflowId, (WfCommand)new WfStart(start.Input), headers, cancellationToken).ConfigureAwait(false);
                return null;
            case StoredSignal signal:
                var recipient = WorkTargetRoute.Get(system, workflow: true, signal.WorkflowType);
                var status = recipient.Outcome is not null
                    ? ((RunSignalReply)await recipient.Ask(signal.WorkflowId,
                        new RunSignal(delivery.Id, WorkValues.Encode(signal.Signal)!), headers, cancellationToken).ConfigureAwait(false)).Status
                    : await SignalLegacy(recipient, signal, delivery, headers, cancellationToken).ConfigureAwait(false);
                if (status == WorkflowSignalStatus.NotStarted && signal.WhenNotStarted == SignalWhenNotStarted.Retry)
                    throw new InvalidOperationException($"Workflow '{signal.WorkflowType}/{signal.WorkflowId}' has not started.");
                return status;
            default:
                throw new InvalidOperationException($"Unknown work '{work.Operation}'.");
        }
    }

    private static async Task<WorkflowSignalStatus> SignalLegacy(WorkTargetRoute recipient, StoredSignal signal,
        WorkDelivery delivery, System.Collections.Immutable.ImmutableDictionary<string, string>? headers,
        CancellationToken cancellationToken)
    {
        var reply = await recipient.Ask(signal.WorkflowId,
            (WfCommand)new WfDeliver(signal.Signal, WantsReply: true, SignalId: delivery.Id), headers, cancellationToken).ConfigureAwait(false);
        return reply is WfDeliveryReply { Value: WfNotStartedReply } ? WorkflowSignalStatus.NotStarted : WorkflowSignalStatus.Accepted;
    }

    private void FinishWork(PendingWork pending, IStoredWork work, WorkStage stage, object? answer, IActorRef origin, Action? then = null)
    {
        var method = WorkRuntime.Continuation(stage == WorkStage.Acknowledged ? work.Options.Then : work.Options.GaveUp, WorkMethods);
        var acknowledged = stage == WorkStage.Acknowledged;
        var hasOutcome = acknowledged ? work.Options.HasAnswer : work.Options.GiveUpHasReason;
        Decision<TCommand, TEvent> decision = method is null ? Decisions.Ignore() :
            WorkRuntime.Continue(method, State, work.Options.Context, NewContext(), hasOutcome,
                !acknowledged && hasOutcome ? GiveUpReason(stage) : answer);
        if (decision is Handled<TCommand, TEvent> { RetryRequested: true } retry)
        {
            if (stage != WorkStage.Acknowledged || !retry.Events.IsDefaultOrEmpty || !retry.Effects.IsDefaultOrEmpty)
                throw new InvalidOperationException("Return ctx.RetryLater() by itself from a work answer continuation.");
            RetryWork(pending, work, origin, failure: null);
            return;
        }
        if (decision is Stashed)
        {
            Stash.Prepend([new Envelope(new ContinueWork(pending.Sequence, pending.Attempt, stage, answer), Self)]);
            then?.Invoke();
            return;
        }
        Handled<TCommand, TEvent> handled = decision switch
        {
            Handled<TCommand, TEvent> result => result,
            Ignored or NotHandled => Decisions.None<TCommand, TEvent>(),
            _ => throw new InvalidOperationException($"Continuation '{method?.Name}' returned an uninitialized decision."),
        };
        Commit(handled, origin, reminder: null, Trigger.FromWork(pending.Sequence, pending.Headers),
            [new WorkSettled(pending.Sequence, (int)stage)], then);
    }

    private void RetryWork(PendingWork pending, IStoredWork work, IActorRef origin, Exception? failure, bool awaitingOutcome = false)
    {
        var policy = work.Options.Policy;
        if (!policy.Allows(pending.Attempt + 1))
        {
            if (failure is not null)
                _log.Warning(failure, "Work {0} ({1}) gave up after {2} attempts.", work.Operation,
                    WorkIdText(pending.Sequence), pending.Attempt);
            FinishWork(pending, work, WorkStage.GaveUp, answer: null, origin);
            return;
        }

        var now = _timeProvider.Now;
        var after = RetryWakeAt(work, now + policy.WaitAfter(pending.Attempt));
        if (!awaitingOutcome && now - work.Options.IssuedAt >= _options.FirstWorkAlertAfter &&
            (!_workAlerts.TryGetValue(pending.Sequence, out var previous) || now - previous >= _options.WorkAlertInterval))
        {
            _workAlerts[pending.Sequence] = now;
            _log.Warning(failure, "Work {0} ({1}) is still failing after {2}. {3}",
                work.Operation, WorkIdText(pending.Sequence), now - work.Options.IssuedAt, work.Options.Description ?? "");
            ObserveWork(pending.Sequence, work, WorkStage.StillFailing, pending.Attempt);
        }

        DeferStashing(async () =>
        {
            // Only make the attempt eligible once the reminder store confirms the write.
            try
            {
                if (!_wakeStored || after < _wakeDue)
                    await StoreWakeAsync(after);
                _retryAt[pending.Sequence] = after;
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
        _ => throw new InvalidOperationException($"Work stage {stage} does not give up."),
    };

    // A retry whose wait crosses the cutoff wakes for expiry. Waking at the cutoff
    // itself would permit that try before the policy's wait ends.
    private static DateTimeOffset RetryWakeAt(IStoredWork work, DateTimeOffset due) =>
        work.Options.NotAfter is { } deadline && deadline < due ? deadline.ToUniversalTime().AddTicks(1) : due;

    private void ObserveWork(long sequence, IStoredWork work, WorkStage stage, int attempt)
    {
        if (_observers.Length == 0) return;
        var observed = new WorkObserved(EntityType, _entityId, WorkIdText(sequence), work, stage, attempt,
            _timeProvider.Now, work.Options.Headers ?? ImmutableDictionary<string, string>.Empty);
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

    private sealed record ContinueWork(long Sequence, int Attempt, WorkStage Stage, object? Answer)
        : INoSerializationVerificationNeeded;

    private sealed class WorkflowOutcomePending
    {
        public static readonly WorkflowOutcomePending Instance = new();
    }
}
