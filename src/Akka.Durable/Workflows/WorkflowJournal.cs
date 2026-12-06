using System.Collections.Immutable;
using Akka.Serialization.V2;

namespace Akka.Durable;

/// <summary>Identifies a replayed step. All fields must match before the step can return its recorded answer.</summary>
[AkkaSerializable(Manifest = "durable-workflow-step-key-v1")]
public sealed record WorkflowStepKey(
    [property: AkkaField(0)] string Kind,
    [property: AkkaField(1)] string? Target = null,
    [property: AkkaField(2)] string? Operation = null,
    [property: AkkaField(3)] string? Expression = null) : IDurableEntityProtocol;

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
    CallSignal,
    CallDeadline,
}

/// <summary>Raised when the current code cannot replay a recorded step.</summary>
public sealed class WorkflowReplayException(int step, WorkflowStepKey? recorded, WorkflowStepKey? current)
    : InvalidOperationException($"Workflow replay mismatch at step {step}. " +
        $"Recorded: {recorded?.ToString() ?? "end of Run"}. Current: {current?.ToString() ?? "end of Run"}. " +
        "Keep the original path for existing inputs or adapt the stored step with an IReadEventAdapter.")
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

// The replay engine knows only this interface. A durable host appends through Persist; a temporary host can
// apply the same records immediately. Append invokes committed after the record is visible to replay.
internal interface IWorkflowJournal
{
    StoredWorkflowStep? Read(int step);
    void Append(IDurableJournalRecord record, Action committed);
}

internal sealed class WorkflowReplay(IWorkflowJournal journal)
{
    private int _step;
    private WorkflowOperation? _pending;
    private bool _suspended;
    private InvalidOperationException? _mismatch;
    private int _unusedCallHandles;

    internal WorkflowOperation? Pending => _pending;
    internal int NextStep => _step + 1;

    internal void CallHandleCreated() => _unusedCallHandles++;
    internal void CallHandleUsed() => _unusedCallHandles--;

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
        if (_pending is not null)
            throw new InvalidOperationException($"Await workflow step {_pending.Step} before creating another operation.");

        var step = ++_step;
        if (journal.Read(step) is { } recorded)
        {
            if (recorded.Key != key)
                throw _mismatch = new WorkflowReplayException(step, recorded.Key, key);
            return recorded;
        }

        _pending = new WorkflowOperation(step, key, request, description);
        return null;
    }

    private void Suspend() => _suspended = true;

    internal bool Evaluate<T>(Durable<T> run, out T outcome)
    {
        if (_mismatch is not null) throw _mismatch;

        try
        {
            if (run.TryGetResult(out outcome))
            {
                if (journal.Read(_step + 1) is { } unread)
                    throw new WorkflowReplayException(unread.Step, unread.Key, null);
                if (_pending is not null)
                    throw new InvalidOperationException($"Workflow step {_pending.Step} was created without being awaited.");
                if (_unusedCallHandles > 0)
                    throw new InvalidOperationException("Pass each service call handle from ctx.Start to an awaited ctx.Wait(handle).");
                return true;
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

internal sealed class WorkflowSuspended : Exception;

internal sealed record WorkflowOperation(int Step, WorkflowStepKey Key, object? Request, string? Description);
