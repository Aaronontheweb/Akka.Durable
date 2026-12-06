using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using Akka.Actor;

namespace Akka.Durable;

/// <summary>The call finished before a signal or deadline won the wait.</summary>
public sealed record WorkflowCallAnswered<TResult>(TResult Answer);

/// <summary>The result of waiting for a call, an incoming signal or a deadline.</summary>
public readonly union WorkflowCallWaitResult<TSignal, TResult>(WorkflowCallAnswered<TResult>, WorkflowSignal<TSignal>, WorkflowDeadline);

public sealed partial class WorkflowContext<TSignal> where TSignal : notnull
{
    /// <summary>Prepares a call that can race a signal or deadline when awaited through its handle.</summary>
    public WorkflowCallHandle<TResult> Start<TResult>(Expression<Func<Task<TResult>>> call, UnboundedRetry? policy = null,
        [CallerArgumentExpression(nameof(call))] string? expression = null) =>
        new(Replay, Call(call, policy, expression));

    /// <summary>Prepares a bounded call. Its give-up value is returned as the call's answer.</summary>
    public WorkflowCallHandle<TResult> Start<TResult>(Expression<Func<Task<TResult>>> call, BoundedRetry policy,
        Func<WorkflowCallFailure, TResult> gaveUp, [CallerArgumentExpression(nameof(call))] string? expression = null) =>
        new(Replay, Call(call, policy, gaveUp, expression));

    /// <summary>Prepares a call with no service result.</summary>
    public WorkflowCallHandle<Done> Start(Expression<Func<Task>> call, UnboundedRetry? policy = null,
        [CallerArgumentExpression(nameof(call))] string? expression = null) =>
        new(Replay, Call(call, policy, expression));

    /// <summary>Prepares a bounded call with no service result.</summary>
    public WorkflowCallHandle<Done> Start(Expression<Func<Task>> call, BoundedRetry policy,
        Func<WorkflowCallFailure, Done> gaveUp, [CallerArgumentExpression(nameof(call))] string? expression = null) =>
        new(Replay, Call(call, policy, gaveUp, expression));

    /// <summary>Runs the call until it answers, a signal arrives, or the optional deadline wins.</summary>
    public WorkflowAwait<WorkflowCallWaitResult<TSignal, TResult>> Wait<TResult>(WorkflowCallHandle<TResult> call,
        DateTimeOffset? until = null)
    {
        ArgumentNullException.ThrowIfNull(call);
        return call.Wait<TSignal>(Replay, until);
    }
}

/// <summary>A service call to pass to one wait in the current run.</summary>
public sealed class WorkflowCallHandle<TResult>
{
    private readonly WorkflowReplay _owner;
    private WorkflowCall<TResult> _call;
    private bool _waited;

    internal WorkflowCallHandle(WorkflowReplay owner, WorkflowCall<TResult> call)
    {
        (_owner, _call) = (owner, call);
        _owner.CallHandleCreated();
    }

    /// <summary>Adds business context to status and failure logs.</summary>
    public WorkflowCallHandle<TResult> Describe(string description)
    {
        EnsureAvailable(_owner);
        _call = _call.Describe(description);
        return this;
    }

    internal WorkflowAwait<WorkflowCallWaitResult<TSignal, TResult>> Wait<TSignal>(WorkflowReplay owner, DateTimeOffset? until)
    {
        EnsureAvailable(owner);
        _waited = true;
        owner.CallHandleUsed();
        return _call.Await<WorkflowCallWaitResult<TSignal, TResult>>(step => step.AnswerKind switch
        {
            WorkflowAnswerKind.Value or WorkflowAnswerKind.GaveUp => new WorkflowCallAnswered<TResult>(_call.Read(step)),
            WorkflowAnswerKind.CallSignal =>
                new WorkflowSignal<TSignal>(WorkflowAnswers.Read<TSignal>(step, WorkflowAnswerKind.CallSignal)),
            WorkflowAnswerKind.CallDeadline => new WorkflowDeadline(step.At),
            _ => throw WorkflowAnswers.Incompatible(step, typeof(WorkflowCallWaitResult<TSignal, TResult>)),
        }, new WorkflowCallRace(until));
    }

    private void EnsureAvailable(WorkflowReplay owner)
    {
        if (!ReferenceEquals(owner, _owner))
            throw new InvalidOperationException("Use a call handle from this execution of Run.");
        if (_waited)
            throw new InvalidOperationException("A call handle can only be used in one Wait. Keep the result of that wait.");
    }
}
