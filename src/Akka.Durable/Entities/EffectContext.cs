using System.Diagnostics.CodeAnalysis;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using Akka.Actor;

namespace Akka.Durable;

/// <summary>Identifies one delivery of recorded work.</summary>
public readonly record struct WorkDelivery(string Id, int Attempt);

/// <summary>
/// The current attempt of an effect: its delivery, its cancellation token, and a way to reach other entities and
/// workflows. Every effect handler gets it as its first parameter.
/// </summary>
public sealed class EffectContext
{
    private readonly ActorSystem _system;
    private readonly ImmutableDictionary<string, string>? _headers;

    internal EffectContext(ActorSystem system, WorkDelivery delivery, CancellationToken cancellationToken,
        ImmutableDictionary<string, string>? headers) =>
        (_system, Delivery, Token, _headers) = (system, delivery, cancellationToken, headers);

    /// <summary>
    /// The delivery of this attempt. <see cref="WorkDelivery.Id"/> stays the same on every attempt of one work item:
    /// pass it to the other system as an idempotency key.
    /// </summary>
    public WorkDelivery Delivery { get; }

    /// <summary>
    /// Cancelled when the attempt runs past <see cref="EntityOptions.WorkTimeout"/> or the entity stops. Pass it on:
    /// an attempt that keeps running after its time-out holds up the next work for the same receiver until it ends.
    /// </summary>
    public CancellationToken Token { get; }

    /// <summary>Asks the target entity and returns its declared reply.</summary>
    public async Task<TReply> Ask<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand, TReply>(EntityTarget<TCommand> target, IReplies<TCommand, TReply> command)
        where TReply : notnull
    {
        var request = target.Request(command);
        var reply = await AskTarget(false, request.Type.Value, request.Id.Value, request.Command).ConfigureAwait(false);
        return reply is TReply answer && answer is not IUnion { Value: null } ? answer :
            throw new InvalidOperationException($"Work addressed to '{request.Type.Value}' expected a {typeof(TReply)} reply.");
    }

    internal async Task<TOutcome> Start<TOutcome>(WorkflowEffectStart<TOutcome> start) where TOutcome : notnull
    {
        var request = start.Request;
        var route = WorkTargetRoute.Get(_system, true, request.Type.Value);
        var started = (RunStartReply)await route.Ask(request.Id.Value, new RunStart(request.Input), _headers,
            Token).ConfigureAwait(false);
        if (started.Finished is not { } finished)
            throw new WorkflowOutcomePending();
        var result = finished.Outcome;
        if (result is not null && route.PackOutcome is { } pack) result = pack(result);
        return result is TOutcome outcome && outcome is not IUnion { Value: null } ? outcome :
            throw new InvalidOperationException($"Workflow '{request.Type.Value}' returned an invalid {typeof(TOutcome)} outcome.");
    }

    /// <summary>Sends a signal with the stable work delivery ID.</summary>
    public async Task<WorkflowSignalStatus> Signal<TSignal>(WorkflowTarget<TSignal> target, TSignal signal,
        SignalWhenNotStarted whenNotStarted = SignalWhenNotStarted.Retry)
    {
        var request = target.Request(signal, whenNotStarted);
        var reply = (RunSignalReply)await AskTarget(true, request.Type.Value, request.Id.Value,
            new RunSignal(Delivery.Id, request.Signal)).ConfigureAwait(false);
        if (reply.Status == WorkflowSignalStatus.NotStarted && whenNotStarted == SignalWhenNotStarted.Retry)
            throw new InvalidOperationException($"Workflow '{request.Type.Value}/{request.Id.Value}' has not started.");
        return reply.Status;
    }

    private Task<object> AskTarget(bool workflow, string type, string id, object command) =>
        WorkTargetRoute.Get(_system, workflow, type).Ask(id, command, _headers, Token);
}

internal sealed class WorkflowOutcomePending : Exception;

/// <summary>A workflow start whose completed outcome is returned to the issuing entity.</summary>
public sealed class WorkflowEffectStart<TOutcome> where TOutcome : notnull
{
    internal WorkflowEffectStart(StartRequest request) => Request = request;

    internal StartRequest Request { get; }
}
