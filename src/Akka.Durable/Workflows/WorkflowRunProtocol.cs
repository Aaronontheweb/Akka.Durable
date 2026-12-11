using System.Collections.Immutable;
using Akka.Serialization.V2;

namespace Akka.Durable;

/// <summary>How a workflow answered a signal delivery.</summary>
public enum WorkflowSignalStatus
{
    Accepted,
    Duplicate,
    NotStarted,
    Closed,
    /// <summary>The run is parked. The signal ID is stored and the run can consume the signal after release.</summary>
    Parked,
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
    Parked,
}

/// <summary>The current condition and replay history of one run.</summary>
public sealed record WorkflowRunStatus<TOutcome>(WorkflowRunState State, TOutcome? Outcome, int? Step,
    WorkflowStepKey? Operation, DateTimeOffset? NextWake, string? Description, string? Error,
    ImmutableArray<StoredWorkflowStep> History)
{
    public IEnumerable<string> ConsumedSignals => History.Select(answer => answer.SignalId).OfType<string>();
    public WorkflowStepKey? PendingCall => State == WorkflowRunState.Running && Operation is { Kind: "Call" } call
        ? call : null;
}

[AkkaSerializable(Manifest = "durable-run-entity-ask-v1")]
internal sealed record RunEntityAsk(
    [property: AkkaField(0)] string DeliveryId,
    [property: AkkaField(1)] object Command) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-run-start-v1")]
internal sealed record RunStart(
    [property: AkkaField(0)] object Input,
    [property: AkkaField(1)] RunParent? Parent = null) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-run-start-reply-v1")]
internal sealed record RunStartReply(
    [property: AkkaField(0)] bool Started,
    [property: AkkaField(1)] RunFinished? Finished = null,
    [property: AkkaField(2)] bool Parked = false) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-run-signal-v1")]
internal sealed record RunSignal(
    [property: AkkaField(0)] string Id,
    [property: AkkaField(1)] object Signal) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-run-signal-reply-v1")]
internal sealed record RunSignalReply(
    [property: AkkaField(0)] WorkflowSignalStatus Status) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-run-inspect-v1", AllowEmpty = true)]
internal sealed record InspectRun : IDurableEntityProtocol
{
    internal static readonly InspectRun Instance = new();
}

[AkkaSerializable(Manifest = "durable-run-accept-step-key-v1")]
internal sealed record AcceptRunStepKey(
    [property: AkkaField(0)] int Step,
    [property: AkkaField(1)] WorkflowStepKey Key) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-run-capture-history-v1", AllowEmpty = true)]
internal sealed record CaptureRunHistory : IDurableEntityProtocol
{
    internal static readonly CaptureRunHistory Instance = new();
}

[AkkaSerializable(Manifest = "durable-run-history-position-v1")]
internal sealed record RunHistoryPosition(
    [property: AkkaField(0)] int Step,
    [property: AkkaField(1)] WorkflowStepKey Key);

[AkkaSerializable(Manifest = "durable-run-history-reply-v1")]
internal sealed record RunHistoryReply(
    [property: AkkaField(0)] object Input,
    [property: AkkaField(1)] string WorkflowName,
    [property: AkkaField(2)] string PersistenceId,
    [property: AkkaField(3)] ImmutableArray<StoredWorkflowStep> Steps,
    [property: AkkaField(4)] ImmutableArray<RunStepChange> Stops,
    [property: AkkaField(5)] ImmutableArray<RunHistoryPosition> Attempts,
    [property: AkkaField(6)] RunHistoryPosition? Pending,
    [property: AkkaField(7)] bool Finished) : IDurableEntityProtocol;

// Keep the step and kind in a known envelope so older readers can park on future changes.
[AkkaSerializable(Manifest = "durable-run-step-change-v1")]
internal sealed record RunStepChange(
    [property: AkkaField(0)] int Step,
    [property: AkkaField(1)] string Kind,
    [property: AkkaField(2)] WorkflowStepKey Key) : IDurableEntityProtocol, IDurableJournalRecord
{
    internal const string AcceptKey = "AcceptKey";
    internal const string StopCall = "StopCall";
}

[AkkaSerializable(Manifest = "durable-run-inspection-v1")]
internal sealed record RunInspection(
    [property: AkkaField(0)] WorkflowRunState State,
    [property: AkkaField(1)] RunFinished? Finished,
    [property: AkkaField(2)] int? Step,
    [property: AkkaField(3)] WorkflowStepKey? Operation,
    [property: AkkaField(4)] DateTimeOffset? NextWake,
    [property: AkkaField(5)] string? Description,
    [property: AkkaField(6)] string? Error,
    [property: AkkaField(7)] ImmutableArray<StoredWorkflowStep> History) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-run-started-v1")]
internal sealed record RunStarted(
    [property: AkkaField(0)] object Input,
    [property: AkkaField(1)] ImmutableDictionary<string, string>? Headers,
    [property: AkkaField(2)] RunParent? Parent = null) : IDurableEntityProtocol, IDurableJournalRecord;

[AkkaSerializable(Manifest = "durable-run-signal-held-v1")]
internal sealed record RunSignalHeld(
    [property: AkkaField(0)] string Id,
    [property: AkkaField(1)] object Signal) : IDurableEntityProtocol, IDurableJournalRecord;

[AkkaSerializable(Manifest = "durable-run-finished-v1")]
internal sealed record RunFinished(
    [property: AkkaField(0)] object Outcome,
    [property: AkkaField(1)] DateTimeOffset At) : IDurableEntityProtocol, IDurableJournalRecord;

// Attempt bookkeeping contains identity and facts about delivery. The next retry date is derived from these facts.
[AkkaSerializable(Manifest = "durable-run-attempt-v1")]
internal sealed record RunAttempt(
    [property: AkkaField(0)] int Step,
    [property: AkkaField(1)] WorkflowStepKey Key,
    [property: AkkaField(2)] int Number,
    [property: AkkaField(3)] DateTimeOffset At) : IDurableEntityProtocol, IDurableJournalRecord;

[AkkaSerializable(Manifest = "durable-run-attempt-failed-v1")]
internal sealed record RunAttemptFailed(
    [property: AkkaField(0)] int Step,
    [property: AkkaField(1)] int Number,
    [property: AkkaField(2)] DateTimeOffset At,
    [property: AkkaField(3)] string Error) : IDurableEntityProtocol, IDurableJournalRecord;

// The wake only exists in Akka.Reminders. It is never appended to the run journal.
[AkkaSerializable(Manifest = "durable-run-wake-v1")]
internal sealed record RunWake(
    [property: AkkaField(0)] int Step,
    [property: AkkaField(1)] DateTimeOffset At,
    [property: AkkaField(2)] bool IsCallDeadline = false,
    [property: AkkaField(3)] int? CallStep = null) : IDurableReminderPayload;
