using System.Collections.Immutable;
using System.Globalization;
using Akka.Actor;
using Akka.Serialization.V2;

namespace Akka.Durable;

/// <summary>Identifies a replayed step. <see cref="Expression"/> is stored for diagnostics.</summary>
[AkkaSerializable(Manifest = "durable-workflow-step-key-v1")]
public sealed record WorkflowStepKey(
    [property: AkkaField(0)] string Kind,
    [property: AkkaField(1)] string? Target = null,
    [property: AkkaField(2)] string? Operation = null,
    [property: AkkaField(3)] string? Expression = null) : IDurableEntityProtocol
{
    internal bool Matches(WorkflowStepKey? other) =>
        other is not null && Kind == other.Kind && Operation == other.Operation &&
        (Target == other.Target || (other.Target is null && HasLegacyPinnedTarget()));

    // Alpha.6 wrote the CLR service on pinned calls too. A CLR-derived operation starts
    // with that service's full name. Preserve the target check for those operations.
    private bool HasLegacyPinnedTarget() =>
        Kind == "Call" && Target is not null && Operation is not null &&
        Target.LastIndexOf('@') is > 0 and var separator &&
        !Operation.StartsWith(Target[..separator] + ".", StringComparison.Ordinal);
}

/// <summary>A committed step answer. An Akka.Persistence read event adapter can replace this record during replay.</summary>
[AkkaSerializable(Manifest = "durable-workflow-step-v1")]
public sealed record StoredWorkflowStep(
    [property: AkkaField(0)] int Step,
    [property: AkkaField(1)] WorkflowStepKey Key,
    [property: AkkaField(2)] WorkflowAnswerKind AnswerKind,
    [property: AkkaField(3)] object? EncodedAnswer = null,
    [property: AkkaField(4)] string? SignalId = null,
    [property: AkkaField(5)] DateTimeOffset At = default,
    [property: AkkaField(6)] ImmutableArray<string> Children = default,
    [property: AkkaField(7)] int? Attempts = null) : IDurableJournalRecord, IDurableEntityProtocol
{
    /// <summary>The application answer after decoding any scalar wrapper.</summary>
    public object? ReadAnswer() => WorkValues.Decode(EncodedAnswer);

    /// <summary>Replaces an answer, including the encoding used for scalar values.</summary>
    public StoredWorkflowStep WithAnswer(object? answer) => this with { EncodedAnswer = WorkValues.Encode(answer) };
}

/// <summary>The kind of answer saved for a workflow step.</summary>
public enum WorkflowAnswerKind
{
    Value,
    Signal,
    Deadline,
    GaveUp,
    Child,
    // Values 5 and 6 belonged to alpha.5 CallSignal and CallDeadline. Do not reuse them.
}

/// <summary>Raised when the current code cannot replay a recorded step.</summary>
public sealed class WorkflowReplayException(int step, WorkflowStepKey? recorded, WorkflowStepKey? current)
    : InvalidOperationException($"Workflow replay mismatch at step {step}. " +
        $"Recorded: {recorded?.ToString() ?? "end of Run"}. Current: {current?.ToString() ?? "end of Run"}. " +
    "Keep the original workflow type for runs in flight or adapt the stored step with an IReadEventAdapter.")
{
    public int Step { get; } = step;
    public WorkflowStepKey? Recorded { get; } = recorded;
    public WorkflowStepKey? Current { get; } = current;
}

internal sealed class WorkflowStepException(int step, WorkflowStepKey? key, string message) : InvalidOperationException(message)
{
    internal int Step { get; } = step;
    internal WorkflowStepKey? Key { get; } = key;
}

// The replay engine reads committed facts. The host decides how to run and persist its pending requests.
internal interface IWorkflowJournal
{
    StoredWorkflowStep? Read(int step);
    RunStepChange? ReadStop(int step);
    (int Step, WorkflowStepKey Key)? NextRecordedAfter(int step);
}

internal sealed class WorkflowReplay(IWorkflowJournal journal)
{
    private int _step;
    private WorkflowOperation? _pending;
    private bool _suspended;
    private InvalidOperationException? _mismatch;
    private readonly List<WorkflowStartedCall> _calls = [];

    internal WorkflowOperation? Pending => _pending;
    internal int NextStep => _step + 1;

    internal IEnumerable<WorkflowOperation> ActiveCalls =>
        _calls.Where(call => call.Answer is null && !call.RecordedStop && !call.Stopped).Select(call => call.Operation);

    internal WorkflowStartedCall StartCall((WorkflowStepKey Key, WorkflowCallRequest Request, string? Description) call)
    {
        EnsureReady();
        var operation = new WorkflowOperation(++_step, call.Key, call.Request, call.Description);
        var answer = journal.Read(_step);
        var stop = journal.ReadStop(_step);
        if ((answer?.Key ?? stop?.Key) is { } key && !key.Matches(call.Key))
            throw _mismatch = new WorkflowReplayException(_step, key, call.Key);
        var started = new WorkflowStartedCall(operation, answer, stop is not null);
        _calls.Add(started);
        return started;
    }

    internal WorkflowAwait<T> WaitCall<T>(WorkflowStartedCall call, DateTimeOffset? until,
        Func<StoredWorkflowStep, T> readWait, Func<StoredWorkflowStep, T> readAnswer)
    {
        EnsureReady();
        var operation = call.Operation;
        if (call.Stopped)
            throw StoppedCall(operation);

        var key = new WorkflowStepKey("WaitCall", operation.Step.ToString(CultureInfo.InvariantCulture));
        // A signal or deadline can have won this wait before the answer was committed.
        if (key.Matches(journal.Read(NextStep)?.Key))
            return Await(key, readWait).OnRead(() => call.Waited = true);
        if (call.Answer is { } answer)
            return new WorkflowAwait<T>(ReadAnswer(answer, readAnswer), () => call.Waited = true);
        if (call.RecordedStop)
            throw _mismatch = StoppedCall(operation);
        return Await(key, readWait, new WorkflowCallWait(operation.Step, until), operation.Description);
    }

    internal WorkflowAwait<Done> StopCall(WorkflowStartedCall call)
    {
        EnsureReady();
        if (call.Answer is not null || call.RecordedStop || call.Stopped)
            return new WorkflowAwait<Done>(Done.Instance, () => call.Stopped = true);
        _pending = StopOperation(call);
        return new WorkflowAwait<Done>(Suspend);
    }

    private static WorkflowOperation StopOperation(WorkflowStartedCall call) =>
        call.Operation with { Request = new WorkflowCallStop() };

    private static WorkflowStepException StoppedCall(WorkflowOperation operation) =>
        new(operation.Step, operation.Key, $"Workflow call handle at step {operation.Step} was stopped.");

    internal WorkflowAwait<T> Await<T>(WorkflowStepKey key, Func<StoredWorkflowStep, T> read, object? request = null,
        string? description = null)
    {
        var answer = Read(key, request, description);
        return answer is null ? new WorkflowAwait<T>(Suspend) : new WorkflowAwait<T>(ReadAnswer(answer, read));
    }

    internal T Inline<T>(WorkflowStepKey key, Func<StoredWorkflowStep, T> read, object? request = null)
    {
        var answer = Read(key, request);
        if (answer is not null) return ReadAnswer(answer, read);
        Suspend();
        throw new WorkflowSuspended();
    }

    private T ReadAnswer<T>(StoredWorkflowStep step, Func<StoredWorkflowStep, T> read)
    {
        try
        {
            return read(step);
        }
        catch (WorkflowStepException error)
        {
            _mismatch = error;
            throw;
        }
    }

    private StoredWorkflowStep? Read(WorkflowStepKey key, object? request, string? description = null)
    {
        EnsureReady();
        var step = ++_step;
        if (journal.Read(step) is { } recorded)
        {
            if (!recorded.Key.Matches(key))
                throw _mismatch = new WorkflowReplayException(step, recorded.Key, key);
            return recorded;
        }

        if (journal.ReadStop(step) is { } stop)
            throw _mismatch = new WorkflowStepException(step, stop.Key, $"Workflow call at step {step} was stopped. Keep the handle path for this run.");

        if (journal.NextRecordedAfter(step) is { } following)
            throw _mismatch = new WorkflowReplayException(following.Step, following.Key, key);

        _pending = new WorkflowOperation(step, key, request, description);
        return null;
    }

    private void EnsureReady()
    {
        if (_pending is not null)
            throw new InvalidOperationException($"Await workflow step {_pending.Step} before creating another operation.");
    }

    private void Suspend() => _suspended = true;

    internal bool Evaluate<T>(Durable<T> run, out T outcome)
    {
        if (_mismatch is not null) throw _mismatch;

        try
        {
            if (run.TryGetResult(out outcome))
            {
                if (journal.NextRecordedAfter(_step) is { } unread)
                    throw new WorkflowReplayException(unread.Step, unread.Key, null);
                if (_pending is not null)
                    throw new InvalidOperationException($"Workflow step {_pending.Step} was created without being awaited.");
                foreach (var call in _calls)
                    if (!call.Waited)
                        throw new WorkflowStepException(call.Operation.Step, call.Operation.Key,
                            $"Pass the service call handle at step {call.Operation.Step} to an awaited ctx.Wait(handle).");

                var active = _calls.FirstOrDefault(call => call.Answer is null && !call.RecordedStop && !call.Stopped);
                if (active is null) return true;
                _pending = StopOperation(active);
                return false;
            }
        }
        catch (WorkflowSuspended) when (_suspended)
        {
            outcome = default!;
        }

        if (!_suspended || _pending is null)
            throw new InvalidOperationException("Workflow Run must await a workflow operation or return its outcome.");
        return false;
    }
}

internal sealed class WorkflowStartedCall(WorkflowOperation operation, StoredWorkflowStep? answer, bool recordedStop)
{
    internal WorkflowOperation Operation { get; set; } = operation;
    internal StoredWorkflowStep? Answer { get; } = answer;
    internal bool RecordedStop { get; } = recordedStop;
    internal bool Waited { get; set; }
    internal bool Stopped { get; set; }
}

internal sealed class WorkflowSuspended : Exception;

internal sealed record WorkflowOperation(int Step, WorkflowStepKey Key, object? Request, string? Description);
