using System.Diagnostics.CodeAnalysis;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using Akka.Actor;

namespace Akka.Durable;

/// <summary>Identifies one delivery of recorded work.</summary>
public readonly record struct WorkDelivery(string Id, int Attempt);

/// <summary>The token and delivery of the current work attempt.</summary>
public static class Durable
{
    private static readonly AsyncLocal<EffectContext?> Current = new();

    public static CancellationToken Token => RequireContext().CancellationToken;

    public static WorkDelivery Delivery => RequireContext().Delivery;

    internal static async Task<object?> Invoke(EffectContext context, Func<Task<object?>> invoke)
    {
        var previous = Current.Value;
        Current.Value = context;
        try
        {
            return await invoke().ConfigureAwait(false);
        }
        finally
        {
            Current.Value = previous;
        }
    }

    private static EffectContext RequireContext() => Current.Value ??
        throw new InvalidOperationException("Use Durable.Token or Durable.Delivery in an effect handler or as a direct argument to a workflow call.");
}

/// <summary>Delivers an effect to another durable entity or workflow.</summary>
public sealed class EffectContext
{
    private readonly ActorSystem _system;
    private readonly ImmutableDictionary<string, string>? _headers;

    internal EffectContext(ActorSystem system, WorkDelivery delivery, CancellationToken cancellationToken,
        ImmutableDictionary<string, string>? headers) =>
        (_system, Delivery, CancellationToken, _headers) = (system, delivery, cancellationToken, headers);

    public WorkDelivery Delivery { get; }
    public CancellationToken CancellationToken { get; }

    /// <summary>Asks the target entity and returns its declared reply.</summary>
    public async Task<TReply> Ask<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand, TReply>(EntityTarget<TCommand> target, IReplies<TCommand, TReply> command)
        where TReply : notnull
    {
        var request = target.Request(command);
        var reply = await AskTarget(false, request.Type.Value, request.Id.Value, request.Command).ConfigureAwait(false);
        return reply is TReply answer && answer is not IUnion { Value: null } ? answer :
            throw new InvalidOperationException($"Work addressed to '{request.Type.Value}' expected a {typeof(TReply)} reply.");
    }

    /// <summary>Starts a durable workflow and waits for its recorded outcome.</summary>
    [Obsolete("Durable await is removed in 0.2.0-beta.1. Use step workflows.")]
    public async Task<TOutcome> Start<TInput, TSignal, TOutcome>(
        WorkflowType<TInput, TSignal, TOutcome> workflow, WorkflowId id, TInput input)
        where TInput : notnull where TSignal : notnull where TOutcome : notnull
    {
        return await Start(workflow.StartWithOutcome(id, input)).ConfigureAwait(false);
    }

    internal async Task<TOutcome> Start<TOutcome>(WorkflowEffectStart<TOutcome> start) where TOutcome : notnull
    {
        var request = start.Request;
        var route = WorkTargetRoute.Get(_system, true, request.Type.Value);
        if (route.IsTemporary)
            throw new InvalidOperationException($"Durable work cannot start temporary workflow '{request.Type.Value}'.");
        route.ValidateStart?.Invoke();
        var started = (RunStartReply)await route.Ask(request.Id.Value, new RunStart(WorkValues.Encode(request.Input)!), _headers,
            CancellationToken).ConfigureAwait(false);
        if (started.Finished is not { } finished)
            throw new WorkflowOutcomePending();
        var result = WorkValues.Decode(finished.Outcome);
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
            new RunSignal(Delivery.Id, WorkValues.Encode(request.Signal)!)).ConfigureAwait(false);
        if (reply.Status == WorkflowSignalStatus.NotStarted && whenNotStarted == SignalWhenNotStarted.Retry)
            throw new InvalidOperationException($"Workflow '{request.Type.Value}/{request.Id.Value}' has not started.");
        return reply.Status;
    }

    private Task<object> AskTarget(bool workflow, string type, string id, object command) =>
        WorkTargetRoute.Get(_system, workflow, type).Ask(id, command, _headers, CancellationToken);
}

internal sealed class WorkflowOutcomePending : Exception;

/// <summary>A workflow start whose completed outcome is returned to the issuing entity.</summary>
public sealed class WorkflowEffectStart<TOutcome> where TOutcome : notnull
{
    internal WorkflowEffectStart(StartRequest request) => Request = request;

    internal StartRequest Request { get; }
}
