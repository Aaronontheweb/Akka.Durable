using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using Akka.Serialization.V2;

namespace Akka.Durable;

/// <summary>A journaled work request. Read event adapters can replace a request as it is replayed.</summary>
public interface IStoredWork : IDurableJournalRecord
{
    StoredWorkOptions Options { get; }
    string Operation { get; }
}

/// <summary>A reference to a service operation or static continuation.</summary>
[AkkaSerializable(Manifest = "durable-work-method-v2")]
public sealed record StoredMethod(
    [property: AkkaField(0)] string Name,
    [property: AkkaField(1)] string? DeclaringType,
    [property: AkkaField(2)] string? Assembly,
    [property: AkkaField(3)] string Signature) : IDurableEntityProtocol
{
    /// <summary>True when the name resolves through the host's durable pin index.</summary>
    public bool IsPinned => DeclaringType is null && Assembly is null;
}

/// <summary>One argument in a stored call.</summary>
public enum StoredArgumentKind
{
    Value,
    CancellationToken,
    Delivery,
}

// slopwatch-ignore-start: SW002 The generated serializer reads and writes the same value through its encoded property.
[SuppressMessage("Akka.Serialization", "AKKASG046", Justification = "EncodedValue serializes this property.")]
// slopwatch-ignore-end
[AkkaSerializable(Manifest = "durable-work-argument-v2")]
public sealed record StoredArgument(
    [property: AkkaField(0)] int Kind,
    object? Value = null) : IDurableEntityProtocol
{
    internal StoredArgument(object? EncodedValue, int Kind) : this(Kind, WorkValues.Decode(EncodedValue)) { }

    [AkkaField(1)]
    internal object? EncodedValue => WorkValues.Encode(Value);
}

/// <summary>The delivery contract captured when a decision issues work.</summary>
// slopwatch-ignore-start: SW002 The generated serializer reads and writes the same value through its encoded property.
[SuppressMessage("Akka.Serialization", "AKKASG046", Justification = "EncodedContext serializes this property.")]
// slopwatch-ignore-end
[AkkaSerializable(Manifest = "durable-work-options-v3")]
public sealed record StoredWorkOptions(
    [property: AkkaField(0)] DateTimeOffset IssuedAt,
    [property: AkkaField(1)] TimeSpan FirstWait,
    [property: AkkaField(2)] TimeSpan MaxWait,
    [property: AkkaField(3)] int AttemptLimit,
    object? Context = null,
    [property: AkkaField(5)] StoredMethod? Then = null,
    [property: AkkaField(6)] StoredMethod? GaveUp = null,
    [property: AkkaField(7)] StoredMethod? Guard = null,
    [property: AkkaField(8)] DateTimeOffset? NotAfter = null,
    [property: AkkaField(9)] string? Description = null,
    [property: AkkaField(10)] ImmutableDictionary<string, string>? Headers = null,
    [property: AkkaField(11)] bool HasAnswer = false,
    [property: AkkaField(12)] bool GiveUpHasReason = false) : IDurableEntityProtocol
{
    internal StoredWorkOptions(DateTimeOffset IssuedAt, TimeSpan FirstWait, TimeSpan MaxWait, int AttemptLimit,
        StoredMethod? Then, StoredMethod? GaveUp, StoredMethod? Guard, DateTimeOffset? NotAfter,
        string? Description, ImmutableDictionary<string, string>? Headers, bool HasAnswer, bool GiveUpHasReason, object? EncodedContext)
        : this(IssuedAt, FirstWait, MaxWait, AttemptLimit, WorkValues.Decode(EncodedContext), Then, GaveUp,
            Guard, NotAfter, Description, Headers, HasAnswer, GiveUpHasReason) { }

    [AkkaField(4)]
    internal object? EncodedContext => WorkValues.Encode(Context);

    internal RetryPolicy Policy => new(FirstWait, MaxWait, AttemptLimit == 0 ? null : AttemptLimit);
}

/// <summary>A call to an application service, written with the decision's events.</summary>
[AkkaSerializable(Manifest = "durable-stored-call-v2")]
public sealed record StoredCall(
    [property: AkkaField(0)] StoredMethod Method,
    [property: AkkaField(1)] ImmutableArray<StoredArgument> Arguments,
    [property: AkkaField(2)] StoredWorkOptions Options) : IStoredWork, IDurableEntityProtocol
{
    public string Operation => Method.Name;

    /// <summary>The supplied business values in parameter order. <see cref="Arguments"/> also includes delivery placeholders.</summary>
    public ImmutableArray<object?> BusinessArguments =>
        [.. Arguments.Where(argument => argument.Kind == (int)StoredArgumentKind.Value).Select(argument => argument.Value)];
}

/// <summary>A request to another entity, with the target's typed command as its payload.</summary>
[AkkaSerializable(Manifest = "durable-stored-ask-v2")]
public sealed record StoredAsk(
    [property: AkkaField(0)] string EntityType,
    [property: AkkaField(1)] string EntityId,
    [property: AkkaField(2)] object Command,
    [property: AkkaField(3)] string ReplyType,
    [property: AkkaField(4)] StoredWorkOptions Options) : IStoredWork, IDurableEntityProtocol
{
    public string Operation => $"{EntityType}.Ask";
}

/// <summary>A signal to a workflow.</summary>
[AkkaSerializable(Manifest = "durable-stored-signal-v2")]
public sealed record StoredSignal(
    [property: AkkaField(0)] string WorkflowType,
    [property: AkkaField(1)] string WorkflowId,
    [property: AkkaField(2)] object Signal,
    [property: AkkaField(3)] StoredWorkOptions Options,
    [property: AkkaField(4)] SignalWhenNotStarted WhenNotStarted = SignalWhenNotStarted.Retry) : IStoredWork, IDurableEntityProtocol
{
    public string Operation => $"{WorkflowType}.Signal";
}

/// <summary>A start request for a durable workflow.</summary>
[AkkaSerializable(Manifest = "durable-stored-start-v2")]
public sealed record StoredStart(
    [property: AkkaField(0)] string WorkflowType,
    [property: AkkaField(1)] string WorkflowId,
    [property: AkkaField(2)] object Input,
    [property: AkkaField(3)] StoredWorkOptions Options) : IStoredWork, IDurableEntityProtocol
{
    public string Operation => $"{WorkflowType}.Start";
}

[AkkaSerializable(Manifest = "durable-work-attempt-v1")]
internal sealed record WorkAttemptStarted(
    [property: AkkaField(0)] long Id,
    [property: AkkaField(1)] int Attempt,
    [property: AkkaField(2)] DateTimeOffset At) : IDurableEntityProtocol, IDurableJournalRecord;

[AkkaSerializable(Manifest = "durable-work-settled-v1")]
internal sealed record WorkSettled(
    [property: AkkaField(0)] long Id,
    [property: AkkaField(1)] int Stage) : IDurableEntityProtocol, IDurableJournalRecord;

/// <summary>The number of pending requests with the same operation and continuation names.</summary>
[AkkaSerializable(Manifest = "durable-work-group-v1")]
public sealed record PendingWorkGroup(
    [property: AkkaField(0)] string Operation,
    [property: AkkaField(1)] int Count,
    [property: AkkaField(2)] string? Then = null,
    [property: AkkaField(3)] string? GaveUp = null,
    [property: AkkaField(4)] string? Guard = null) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-get-work-v1", AllowEmpty = true)]
internal sealed record GetPendingWork : IDurableEntityProtocol
{
    public static readonly GetPendingWork Instance = new();
}

[AkkaSerializable(Manifest = "durable-pending-work-reply-v1")]
internal sealed record PendingWorkReply(
    [property: AkkaField(0)] ImmutableArray<PendingWorkGroup> Groups) : IDurableEntityProtocol;


// A retry's due time is derived from the last attempt start and policy after recovery.
[AkkaSerializable(Manifest = "durable-pending-work-v1")]
internal sealed record PendingWork(
    [property: AkkaField(0)] long Sequence,
    [property: AkkaField(1)] object Request,
    [property: AkkaField(2)] int Attempt,
    [property: AkkaField(3)] DateTimeOffset StartedAt) : IDurableEntityProtocol
{
    internal IStoredWork Work => (IStoredWork)Request;
    internal ImmutableDictionary<string, string>? Headers => Work.Options.Headers;
}

[AkkaSerializable(Manifest = "durable-work-wake-v1", AllowEmpty = true)]
internal sealed record WorkWake([property: AkkaField(0)] DateTimeOffset? At = null) : IDurableEntityProtocol
{
    public const string Key = "durable-work-wake";
}

[AkkaSerializable(Manifest = "durable-entity-work-snapshot-v1")]
internal sealed record EntitySnapshot(
    [property: AkkaField(0)] object State,
    [property: AkkaField(1)] ImmutableArray<PendingWork> Pending) : IDurableEntityProtocol, IDurableJournalRecord;
