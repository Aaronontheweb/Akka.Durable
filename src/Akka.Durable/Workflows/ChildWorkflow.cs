using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using Akka.Serialization.V2;

namespace Akka.Durable;

/// <summary>The child completed before a signal or deadline won the wait.</summary>
public sealed record WorkflowChildOutcome<TOutcome>(TOutcome Outcome);

/// <summary>The result of waiting for a child, an incoming signal or a deadline.</summary>
public readonly union WorkflowChildWaitResult<TSignal, TOutcome>(WorkflowChildOutcome<TOutcome>, WorkflowSignal<TSignal>, WorkflowDeadline);

public sealed partial class WorkflowContext<TSignal> where TSignal : notnull
{
    /// <summary>Starts a child at this position. Replay uses the same child ID.</summary>
    public WorkflowHandle<TChildSignal, TOutcome> Start<TInput, TChildSignal, TOutcome>(
        WorkflowType<TInput, TChildSignal, TOutcome> workflow, TInput input,
        [CallerArgumentExpression(nameof(input))] string? expression = null)
        where TInput : notnull where TChildSignal : notnull where TOutcome : notnull
    {
        ArgumentNullException.ThrowIfNull(workflow);
        ArgumentNullException.ThrowIfNull(input);
        var position = Replay.NextStep;
        var child = new ChildAddress(workflow.Name.Value, ChildAddress.IdFor(Type.Value, Id.Value, position), position);
        var id = Replay.Inline(new WorkflowStepKey("Start", child.Type, child.Id, expression), WorkflowAnswers.Value<string>,
            new StartChild(child, input, typeof(TOutcome)));
        if (id != child.Id)
            throw new InvalidOperationException($"Workflow step {position} recorded child {id} but expected {child.Id}.");
        return new(child, Replay);
    }

    /// <summary>Waits for the first accepted child outcome, signal or deadline.</summary>
    public WorkflowAwait<WorkflowChildWaitResult<TSignal, TOutcome>> Wait<TChildSignal, TOutcome>(
        WorkflowHandle<TChildSignal, TOutcome> child, DateTimeOffset until) where TChildSignal : notnull
    {
        ArgumentNullException.ThrowIfNull(child);
        child.CheckOwner(Replay);
        return Replay.Await<WorkflowChildWaitResult<TSignal, TOutcome>>(
            new WorkflowStepKey("WaitChildUntil", child.Address.Type, child.Address.Id), step => step.AnswerKind switch
            {
                WorkflowAnswerKind.Child => new WorkflowChildOutcome<TOutcome>(WorkflowAnswers.Read<TOutcome>(step, WorkflowAnswerKind.Child)),
                WorkflowAnswerKind.Signal => new WorkflowSignal<TSignal>(WorkflowAnswers.Signal<TSignal>(step)),
                WorkflowAnswerKind.Deadline => new WorkflowDeadline(step.At),
                _ => throw WorkflowAnswers.Incompatible(step, typeof(WorkflowChildWaitResult<TSignal, TOutcome>)),
            }, new WorkflowWait(until, child.Address));
    }

    /// <summary>Waits for all listed children and returns their outcomes in handle order.</summary>
    public WorkflowAwait<ImmutableArray<TOutcome>> WhenAll<TChildSignal, TOutcome>(
        params WorkflowHandle<TChildSignal, TOutcome>[] children) where TChildSignal : notnull
    {
        ArgumentNullException.ThrowIfNull(children);
        if (children.Length == 0) throw new ArgumentException("Supply at least one child handle.", nameof(children));
        foreach (var child in children)
        {
            ArgumentNullException.ThrowIfNull(child);
            child.CheckOwner(Replay);
        }
        var addresses = children.Select(handle => handle.Address).ToImmutableArray();
        if (addresses.Distinct().Count() != addresses.Length)
            throw new ArgumentException("Supply each child handle once.", nameof(children));
        var key = new WorkflowStepKey("WhenAll", Operation: string.Join(",", addresses.Select(child => child.StartStep)));
        return Replay.Await(key, ReadAll<TOutcome>, new JoinChildren(addresses));
    }

    private static ImmutableArray<TOutcome> ReadAll<TOutcome>(StoredWorkflowStep step)
    {
        var outcomes = WorkflowAnswers.Read<ChildOutcomes>(step, WorkflowAnswerKind.Child);
        return [.. outcomes.Results.Select(result => WorkValues.Decode(result.Outcome) is TOutcome outcome
            ? outcome : throw WorkflowAnswers.Incompatible(step, typeof(TOutcome)))];
    }
}

/// <summary>A child started by this workflow. Await it to read the child's typed outcome.</summary>
public sealed class WorkflowHandle<TSignal, TOutcome> where TSignal : notnull
{
    private readonly WorkflowReplay _replay;
    internal ChildAddress Address { get; }

    internal WorkflowHandle(ChildAddress address, WorkflowReplay replay) => (Address, _replay) = (address, replay);

    public WorkflowId Id => new(Address.Id);

    public WorkflowAwait<TOutcome> GetAwaiter() => _replay.Await(new WorkflowStepKey("Child", Address.Type, Address.Id),
        step => WorkflowAnswers.Read<TOutcome>(step, WorkflowAnswerKind.Child), Address);

    /// <summary>Sends a signal in the child's protocol. The signal ID is the parent's step ID.</summary>
    public WorkflowAwait<WorkflowSignalStatus> Signal(TSignal signal,
        [CallerArgumentExpression(nameof(signal))] string? expression = null)
    {
        ArgumentNullException.ThrowIfNull(signal);
        return _replay.Await(new WorkflowStepKey("SignalChild", Address.Type, Address.Id, expression),
            step => (WorkflowSignalStatus)WorkflowAnswers.Value<int>(step), new SignalChild(Address, signal));
    }

    internal void CheckOwner(WorkflowReplay replay)
    {
        if (!ReferenceEquals(replay, _replay))
            throw new InvalidOperationException("Use a child handle from this execution of Run.");
    }
}

internal sealed record ChildAddress(string Type, string Id, int StartStep)
{
    internal static string IdFor(string parentType, string parentId, int step) =>
        $"{Uri.EscapeDataString(parentType)}/{Uri.EscapeDataString(parentId)}/{step}";
}

internal sealed record StartChild(ChildAddress Address, object Input, Type Outcome);
internal sealed record SignalChild(ChildAddress Address, object Signal);
internal sealed record JoinChildren(ImmutableArray<ChildAddress> Addresses);

[AkkaSerializable(Manifest = "durable-run-parent-v1")]
internal sealed record RunParent(
    [property: AkkaField(0)] string Type,
    [property: AkkaField(1)] string Id,
    [property: AkkaField(2)] int Step) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-run-child-finished-v1")]
internal sealed record RunChildFinished(
    [property: AkkaField(0)] string Type,
    [property: AkkaField(1)] string Id,
    [property: AkkaField(2)] int StartStep,
    [property: AkkaField(3)] object Outcome) : IDurableEntityProtocol, IDurableJournalRecord;

[AkkaSerializable(Manifest = "durable-run-child-outcomes-v1")]
internal sealed record ChildOutcomes(
    [property: AkkaField(0)] ImmutableArray<RunChildFinished> Results) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-run-child-ack-v1", AllowEmpty = true)]
internal sealed record RunChildAck : IDurableEntityProtocol, IDurableJournalRecord
{
    internal static readonly RunChildAck Instance = new();
}
