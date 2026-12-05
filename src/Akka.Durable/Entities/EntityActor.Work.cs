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

    private IStoredWork Issue(WorkItem item, DateTimeOffset now, ImmutableDictionary<string, string>? headers)
    {
        var continuation = item.Continuations;
        if (continuation.StateType is not null && (continuation.StateType != typeof(TState) ||
            continuation.CommandType != typeof(TCommand) || continuation.EventType != typeof(TEvent)))
            throw new InvalidOperationException($"The work of [{EntityType.Value}] must use the entity's own state, command and event types.");

        var options = new StoredWorkOptions(now, item.Policy.First, item.Policy.Max, item.Policy.Attempts ?? 0,
            continuation.Context, WorkRuntime.RememberContinuation(continuation.Then),
            WorkRuntime.RememberContinuation(continuation.GaveUp), WorkRuntime.RememberContinuation(continuation.Guard),
            continuation.NotAfter, item.Description, headers, continuation.HasAnswer);

        IStoredWork stored = item.Request switch
        {
            CallRequest request => new StoredCall(WorkRuntime.RememberOperation(request.Call),
                [.. request.Call.Arguments.Select(ToStoredArgument)], options),
            AskRequest request => new StoredAsk(request.Type.Value, request.Id.Value, request.Command,
                request.ReplyType.ToString(), options),
            SignalRequest request => new StoredSignal(request.Type.Value, request.Id.Value, request.Signal, options),
            StartRequest request => new StoredStart(request.Type.Value, request.Id.Value, request.Input, options),
            _ => throw new InvalidOperationException("Unknown durable work request."),
        };
        Validate(stored, recovering: false);
        return stored;
    }

    private static StoredArgument ToStoredArgument(CallArgument argument) => argument.Kind switch
    {
        CallArgumentKind.Value => new StoredArgument((int)StoredArgumentKind.Value, argument.Value),
        CallArgumentKind.Token => new StoredArgument((int)StoredArgumentKind.CancellationToken),
        CallArgumentKind.Delivery => new StoredArgument((int)StoredArgumentKind.Delivery),
        _ => throw new InvalidOperationException("Unknown service argument kind."),
    };

    private void Validate(IStoredWork work, bool recovering)
    {
        var options = work.Options;
        var then = WorkRuntime.Continuation(options.Then);
        var gaveUp = WorkRuntime.Continuation(options.GaveUp);
        var guard = WorkRuntime.Continuation(options.Guard);
        if (options.AttemptLimit > 0 && gaveUp is null)
            throw new InvalidOperationException($"Work '{work.Operation}' has a bounded policy. Supply gaveUp: with a named static method.");

        Type? answer = null;
        switch (work)
        {
            case StoredCall call:
                var method = WorkRuntime.Operation(call.Method);
                var serviceType = WorkRuntime.ResolveType(call.Method);
                var registered = _services.GetService<IServiceProviderIsService>()?.IsService(serviceType)
                    ?? IsServiceInScope(serviceType);
                if (!registered)
                    throw new InvalidOperationException($"Work '{work.Operation}' requires service {serviceType.FullName}. " +
                        $"Register it in the host, for example with services.AddScoped<{serviceType.Name}, YourImplementation>().");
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
                        EnsureWorkSerializer(work, argument.Value);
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
                if (!recovering) EnsureWorkSerializer(work, signal.Signal);
                break;
            case StoredStart start:
                ValidateTarget(start.WorkflowType, workflow: true, start.Input, isInput: true);
                if (!recovering) EnsureWorkSerializer(work, start.Input);
                break;
        }

        if (!recovering)
            EnsureWorkSerializer(work, options.Context);
        ValidateContinuation(options.Then, then, options.Context, answer, guard: false);
        ValidateContinuation(options.GaveUp, gaveUp, options.Context, answer: null, guard: false);
        ValidateContinuation(options.Guard, guard, options.Context, answer: null, guard: true);
    }

    private void ValidateTarget(string name, bool workflow, object payload, bool isInput)
    {
        var route = WorkTargetRoute.Get(Context.System, workflow, name);
        var type = isInput ? route.Input! : route.Protocol;
        if (!type.IsInstanceOfType(payload) || payload is System.Runtime.CompilerServices.IUnion { Value: null })
            throw new InvalidOperationException($"Work addressed to '{name}' must carry a valid {type}.");
    }

    private void EnsureWorkSerializer(IStoredWork work, object? value)
    {
        if (value is not null && !DurableEntityHostingExtensions.HasOwnSerializer(Context.System.Serialization, value.GetType()))
            throw new InvalidOperationException($"Work '{work.Operation}' carries a {value.GetType()}, which has no bound serializer. " +
                "Register its serializer with WithCustomSerializer before issuing the work.");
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
        _pending[sequence] = new PendingEffect(sequence, work, work.Options.IssuedAt,
            StoredPolicy.Of(work.Options.Policy), 1, NextAttemptAt(work.Options.IssuedAt, work.Options.Policy, 1), work.Options.Headers);

    private void Track(WorkAttemptStarted attempt)
    {
        if (_pending.TryGetValue(attempt.Id, out var pending) && pending.Effect is IStoredWork work)
            _pending[attempt.Id] = pending with { Attempt = attempt.Attempt, NextAt = NextAttemptAt(attempt.At, work.Options.Policy, attempt.Attempt) };
    }

    private void StartWork(PendingEffect pending, IStoredWork work, IActorRef origin)
    {
        var guard = WorkRuntime.Continuation(work.Options.Guard);
        if (guard is not null && WorkRuntime.Invoke(guard, null,
                guard.GetParameters().Length == 1 ? [State] : [State, work.Options.Context]) is false)
        {
            FinishWork(pending, work, WorkStage.Skipped, answer: null, origin);
            return;
        }

        if (work.Options.NotAfter is { } deadline && _timeProvider.Now >= deadline)
        {
            FinishWork(pending, work, WorkStage.Expired, answer: null, origin);
            return;
        }

        var delivery = new WorkDelivery(EffectIdText(pending.Sequence), pending.Attempt);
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
                return await WorkRuntime.Call(call, services, delivery, cancellationToken).ConfigureAwait(false);
            case StoredAsk ask:
                var answer = await WorkTargetRoute.Get(system, workflow: false, ask.EntityType)
                    .Ask(ask.EntityId, ask.Command, headers, cancellationToken).ConfigureAwait(false);
                if (ask.Options.HasAnswer && answer.GetType().ToString() != ask.ReplyType)
                    throw new InvalidOperationException($"Work '{ask.Operation}' expected a {ask.ReplyType} reply, but received {answer.GetType()}.");
                return answer;
            case StoredStart start:
                await WorkTargetRoute.Get(system, workflow: true, start.WorkflowType)
                    .Ask(start.WorkflowId, (WfCommand)new WfStart(start.Input), headers, cancellationToken).ConfigureAwait(false);
                return null;
            case StoredSignal signal:
                var reply = await WorkTargetRoute.Get(system, workflow: true, signal.WorkflowType)
                    .Ask(signal.WorkflowId, (WfCommand)new WfDeliver(signal.Signal, WantsReply: true, SignalId: delivery.Id),
                        headers, cancellationToken).ConfigureAwait(false);
                if (reply is WfDeliveryReply { Value: WfNotStartedReply })
                    throw new InvalidOperationException($"Workflow '{signal.WorkflowType}/{signal.WorkflowId}' has not started.");
                return null;
            default:
                throw new InvalidOperationException($"Unknown work '{work.Operation}'.");
        }
    }

    private void FinishWork(PendingEffect pending, IStoredWork work, WorkStage stage, object? answer, IActorRef origin, Action? then = null)
    {
        var method = WorkRuntime.Continuation(stage == WorkStage.Acknowledged ? work.Options.Then : work.Options.GaveUp);
        Decision<TCommand, TEvent> decision = method is null ? Decisions.Ignore() :
            WorkRuntime.Continue(method, State, work.Options.Context, NewContext(),
                stage == WorkStage.Acknowledged && work.Options.HasAnswer, answer);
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

    private void RetryWork(PendingEffect pending, IStoredWork work, IActorRef origin, Exception? failure)
    {
        var policy = work.Options.Policy;
        if (!policy.Allows(pending.Attempt + 1))
        {
            FinishWork(pending, work, WorkStage.GaveUp, answer: null, origin);
            return;
        }

        var now = _timeProvider.Now;
        var after = now + policy.WaitAfter(pending.Attempt);
        if (work.Options.NotAfter is { } deadline && deadline < after)
            after = deadline;
        if (now - pending.IssuedAt >= _options.FirstWorkAlertAfter &&
            (!_workAlerts.TryGetValue(pending.Sequence, out var previous) || now - previous >= _options.WorkAlertInterval))
        {
            _workAlerts[pending.Sequence] = now;
            _log.Warning(failure, "Work {0} ({1}) is still failing after {2}. {3}",
                work.Operation, EffectIdText(pending.Sequence), now - pending.IssuedAt, work.Options.Description ?? "");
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
                _log.Error(error, "Could not store the retry reminder for work {0} ({1}).", work.Operation, EffectIdText(pending.Sequence));
                if (!origin.IsNobody() && !origin.Equals(Context.System.DeadLetters))
                    origin.Tell(new Status.Failure(error), Self);
            }
            StopIfRequested();
        });
    }

    private void ObserveWork(long sequence, IStoredWork work, WorkStage stage, int attempt)
    {
        if (_observers.Length == 0) return;
        var observed = new WorkObserved(EntityType, _entityId, EffectIdText(sequence), work, stage, attempt,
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
}
