using Akka.Serialization.V2;

namespace Akka.Durable;

/// <summary>How a workflow answered a signal delivery.</summary>
public enum WorkflowSignalStatus
{
    Accepted,
    Duplicate,
    NotStarted,
    Closed,
}

/// <summary>Whether entity work is complete when the target run has no start record.</summary>
public enum SignalWhenNotStarted
{
    /// <summary>Keep delivering until the workflow starts.</summary>
    Retry,

    /// <summary>Settle this delivery without creating or changing a run.</summary>
    Acknowledge,
}

/// <summary>The current condition of a workflow run.</summary>
public enum WorkflowRunState
{
    NotStarted,
    Running,
    Finished,
}

[AkkaSerializable(Manifest = "durable-run-start-v1")]
internal sealed record RunStart(
    [property: AkkaField(0)] object Input) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-run-start-reply-v1")]
internal sealed record RunStartReply(
    [property: AkkaField(0)] bool Started,
    [property: AkkaField(1)] RunFinished? Finished = null) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-run-signal-v1")]
internal sealed record RunSignal(
    [property: AkkaField(0)] string? Id,
    [property: AkkaField(1)] object Signal) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-run-signal-reply-v1")]
internal sealed record RunSignalReply(
    [property: AkkaField(0)] WorkflowSignalStatus Status) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-run-finished-v1")]
internal sealed record RunFinished(
    [property: AkkaField(0)] object Outcome,
    [property: AkkaField(1)] DateTimeOffset At) : IDurableEntityProtocol;
