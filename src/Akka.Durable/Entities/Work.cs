using System.Diagnostics.CodeAnalysis;

namespace Akka.Durable;

/// <summary>Work that a decision can record and send after its events commit.</summary>
public abstract record WorkItem
{
    private protected WorkItem() { }

    public string? Description { get; private protected init; }

    /// <summary>Sets the text reported when attempts keep failing.</summary>
    public virtual WorkItem Describe(string description)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(description);
        return this with { Description = description };
    }

    internal abstract WorkRequest Request { get; }
    internal abstract RetryPolicy Policy { get; }
}

/// <summary>Constructs durable work from an effect record.</summary>
public static class Work
{
    public static WorkItem Issue<TEffect>(TEffect effect) where TEffect : notnull
    {
        ArgumentNullException.ThrowIfNull(effect);
        return new TargetWork(new EffectRequest(effect), Retry.Default);
    }
}

/// <summary>A typed address for building an ask from a decision.</summary>
public sealed class EntityTarget<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand>
{
    internal EntityTarget(EntityTypeName type, EntityId id) => (Type, Id) = (type, id);

    public EntityTypeName Type { get; }
    public EntityId Id { get; }

    public WorkItem Ask<TReply>(IReplies<TCommand, TReply> command, UnboundedRetry? policy = null)
        where TReply : notnull => new TargetWork(Request(command), policy ?? Retry.Default);

    internal AskRequest Request<TReply>(IReplies<TCommand, TReply> command) where TReply : notnull
    {
        return new AskRequest(Type, Id, ReplyCommand<TCommand>.Convert(command)!, typeof(TCommand), typeof(TReply));
    }
}

/// <summary>A typed address for building a signal from a decision.</summary>
public sealed class WorkflowTarget<TSignal>
{
    private readonly WorkflowTypeName _type;
    private readonly WorkflowId _id;

    private readonly bool _hasExplicitName;

    private readonly Func<TSignal, object>? _pack;

    internal WorkflowTarget(WorkflowTypeName type, WorkflowId id, bool hasExplicitName, Func<TSignal, object>? pack = null) =>
        (_type, _id, _hasExplicitName, _pack) = (type, id, hasExplicitName, pack);

    public WorkItem Signal(TSignal signal, SignalWhenNotStarted whenNotStarted = SignalWhenNotStarted.Retry) =>
        new TargetWork(Request(signal, whenNotStarted), Retry.Default);

    /// <summary>Delivers the signal and returns one of the two outcome records based on the acknowledgement status.</summary>
    public WorkItem Signal(TSignal signal, object delivered, object notDelivered,
        SignalWhenNotStarted whenNotStarted = SignalWhenNotStarted.Retry)
    {
        ArgumentNullException.ThrowIfNull(delivered);
        ArgumentNullException.ThrowIfNull(notDelivered);
        return new TargetWork(Request(signal, whenNotStarted) with { Delivered = delivered, NotDelivered = notDelivered },
            Retry.Default);
    }

    internal SignalRequest Request(TSignal signal, SignalWhenNotStarted whenNotStarted)
    {
        ArgumentNullException.ThrowIfNull(signal);
        if (whenNotStarted is not (SignalWhenNotStarted.Retry or SignalWhenNotStarted.Acknowledge))
            throw new ArgumentOutOfRangeException(nameof(whenNotStarted));
        return new SignalRequest(_type, _id, _pack is null ? signal : _pack(signal), typeof(TSignal), whenNotStarted, _hasExplicitName);
    }
}

internal abstract record WorkRequest;
internal sealed record EffectRequest(object Effect) : WorkRequest;
internal sealed record AskRequest(EntityTypeName Type, EntityId Id, object Command, Type CommandType, Type ReplyType) : WorkRequest;
internal sealed record SignalRequest(WorkflowTypeName Type, WorkflowId Id, object Signal, Type SignalType,
    SignalWhenNotStarted WhenNotStarted, bool HasExplicitName) : WorkRequest
{
    internal object? Delivered { get; init; }
    internal object? NotDelivered { get; init; }
}
internal sealed record StartRequest(WorkflowTypeName Type, WorkflowId Id, object Input, Type InputType, bool HasExplicitName) : WorkRequest;

internal sealed record TargetWork(WorkRequest Target, RetryPolicy RetryPolicy) : WorkItem
{
    internal override WorkRequest Request => Target;
    internal override RetryPolicy Policy => RetryPolicy;
}
