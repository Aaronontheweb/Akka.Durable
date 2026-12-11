using System.Collections.Immutable;
using Akka.Serialization.V2;

namespace Akka.Durable;

/// <summary>A journaled work request. Read event adapters can replace a request as it is replayed.</summary>
public interface IStoredWork : IDurableJournalRecord
{
    StoredWorkOptions Options { get; }
    string Operation { get; }
}

/// <summary>Bookkeeping for a journaled entity delivery.</summary>
[AkkaSerializable(Manifest = "durable-work-options-v3")]
public sealed record StoredWorkOptions(
    [property: AkkaField(0)] DateTimeOffset IssuedAt,
    [property: AkkaField(1)] string? Description = null,
    [property: AkkaField(2)] ImmutableDictionary<string, string>? Headers = null) : IDurableEntityProtocol;

/// <summary>An application effect record written with the decision's events.</summary>
[AkkaSerializable(Manifest = "durable-stored-effect-v3")]
public sealed record StoredEffect(
    [property: AkkaField(0)] object Effect,
    [property: AkkaField(1)] StoredWorkOptions Options) : IStoredWork, IDurableEntityProtocol
{
    public string Operation => Effect.GetType().Name;
}

/// <summary>A request to another entity, with the target's typed command as its payload.</summary>
[AkkaSerializable(Manifest = "durable-stored-ask-v3")]
public sealed record StoredAsk(
    [property: AkkaField(0)] string EntityType,
    [property: AkkaField(1)] string EntityId,
    [property: AkkaField(2)] object Command,
    [property: AkkaField(3)] StoredWorkOptions Options,
    [property: AkkaField(4)] TimeSpan FirstWait,
    [property: AkkaField(5)] TimeSpan MaxWait) : IStoredWork, IDurableEntityProtocol
{
    public string Operation => $"{EntityType}.Ask";
}

/// <summary>A signal to a workflow.</summary>
[AkkaSerializable(Manifest = "durable-stored-signal-v4")]
public sealed record StoredSignal(
    [property: AkkaField(0)] string WorkflowType,
    [property: AkkaField(1)] string WorkflowId,
    [property: AkkaField(2)] object Signal,
    [property: AkkaField(3)] StoredWorkOptions Options,
    [property: AkkaField(4)] SignalWhenNotStarted WhenNotStarted = SignalWhenNotStarted.Retry) : IStoredWork, IDurableEntityProtocol
{
    /// <summary>The application outcome for an accepted, duplicate or parked signal.</summary>
    [AkkaField(5)]
    public object? Delivered { get; init; }

    /// <summary>The application outcome for a closed or acknowledged unstarted run.</summary>
    [AkkaField(6)]
    public object? NotDelivered { get; init; }

    internal (object? Value, string Argument) OutcomeFor(WorkflowSignalStatus status) => status switch
    {
        WorkflowSignalStatus.Accepted or WorkflowSignalStatus.Duplicate or WorkflowSignalStatus.Parked =>
            (WorkValues.Decode(Delivered), "delivered"),
        WorkflowSignalStatus.NotStarted when WhenNotStarted == SignalWhenNotStarted.Retry =>
            throw new InvalidOperationException($"Workflow '{WorkflowType}/{WorkflowId}' has not started."),
        WorkflowSignalStatus.Closed or WorkflowSignalStatus.NotStarted =>
            (WorkValues.Decode(NotDelivered), "notDelivered"),
        _ => throw new ArgumentOutOfRangeException(nameof(status), status, "Unknown workflow signal status."),
    };

    public string Operation => $"{WorkflowType}.Signal";
}

/// <summary>A start request for a durable workflow.</summary>
[AkkaSerializable(Manifest = "durable-stored-start-v3")]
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

/// <summary>The number of pending requests with the same effect or destination.</summary>
[AkkaSerializable(Manifest = "durable-work-group-v3")]
public sealed record PendingWorkGroup(
    [property: AkkaField(0)] string Operation,
    [property: AkkaField(1)] int Count) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-get-work-v1", AllowEmpty = true)]
internal sealed record GetPendingWork : IDurableEntityProtocol
{
    public static readonly GetPendingWork Instance = new();
}

[AkkaSerializable(Manifest = "durable-pending-work-reply-v1")]
internal sealed record PendingWorkReply(
    [property: AkkaField(0)] ImmutableArray<PendingWorkGroup> Groups) : IDurableEntityProtocol;


// A retry's due time is derived from the last attempt start and policy after recovery.
[AkkaSerializable(Manifest = "durable-pending-work-v3")]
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
internal sealed record WorkWake([property: AkkaField(0)] DateTimeOffset? At = null) : IDurableReminderPayload
{
    public const string Key = "durable-work-wake";
}

[AkkaSerializable(Manifest = "durable-entity-work-snapshot-v3")]
internal sealed record EntitySnapshot(
    [property: AkkaField(0)] object? State,
    [property: AkkaField(1)] ImmutableArray<PendingWork> Pending) : IDurableEntityProtocol, IDurableJournalRecord;
