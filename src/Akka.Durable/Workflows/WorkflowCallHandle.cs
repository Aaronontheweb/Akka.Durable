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
    /// <summary>Starts a call at the next step and returns a handle that can be waited on again.</summary>
    public WorkflowCallHandle<TResult> Start<TResult>(Expression<Func<Task<TResult>>> call, UnboundedRetry? policy = null,
        [CallerArgumentExpression(nameof(call))] string? expression = null) =>
        new(Replay, Call(call, policy, expression));

    /// <summary>Starts a bounded call. Its give-up value is returned as the call's answer.</summary>
    public WorkflowCallHandle<TResult> Start<TResult>(Expression<Func<Task<TResult>>> call, BoundedRetry policy,
        Func<WorkflowCallFailure, TResult> gaveUp, [CallerArgumentExpression(nameof(call))] string? expression = null) =>
        new(Replay, Call(call, policy, gaveUp, expression));

    /// <summary>Starts a call with no service result.</summary>
    public WorkflowCallHandle<Done> Start(Expression<Func<Task>> call, UnboundedRetry? policy = null,
        [CallerArgumentExpression(nameof(call))] string? expression = null) =>
        new(Replay, Call(call, policy, expression));

    /// <summary>Starts a bounded call with no service result.</summary>
    public WorkflowCallHandle<Done> Start(Expression<Func<Task>> call, BoundedRetry policy,
        Func<WorkflowCallFailure, Done> gaveUp, [CallerArgumentExpression(nameof(call))] string? expression = null) =>
        new(Replay, Call(call, policy, gaveUp, expression));

    /// <summary>Waits for the call answer, a signal or a deadline. A signal or deadline leaves the call running.</summary>
    public WorkflowAwait<WorkflowCallWaitResult<TSignal, TResult>> Wait<TResult>(WorkflowCallHandle<TResult> call,
        DateTimeOffset? until = null)
    {
        ArgumentNullException.ThrowIfNull(call);
        return call.Wait<TSignal>(Replay, until);
    }
}

/// <summary>A service call started by this execution of Run.</summary>
public sealed class WorkflowCallHandle<TResult>
{
    private readonly WorkflowReplay _owner;
    private readonly WorkflowCall<TResult> _call;
    private readonly WorkflowStartedCall _started;

    internal WorkflowCallHandle(WorkflowReplay owner, WorkflowCall<TResult> call) =>
        (_owner, _call, _started) = (owner, call, owner.StartCall(call.Operation()));

    /// <summary>Adds business context to status and failure logs.</summary>
    public WorkflowCallHandle<TResult> Describe(string description)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(description);
        _started.Operation = _started.Operation with { Description = description };
        return this;
    }

    /// <summary>Stops retries and removes the call's wake. An attempt already sent may have done its work.</summary>
    public WorkflowAwait<Done> Stop() => _owner.StopCall(_started);

    internal WorkflowAwait<WorkflowCallWaitResult<TSignal, TResult>> Wait<TSignal>(WorkflowReplay owner, DateTimeOffset? until)
    {
        if (!ReferenceEquals(owner, _owner))
            throw new InvalidOperationException("Use a call handle from this execution of Run.");

        return owner.WaitCall<WorkflowCallWaitResult<TSignal, TResult>>(_started, until, step => step.AnswerKind switch
        {
            WorkflowAnswerKind.Signal => new WorkflowSignal<TSignal>(WorkflowAnswers.Signal<TSignal>(step)),
            WorkflowAnswerKind.Deadline => new WorkflowDeadline(step.At),
            _ => throw WorkflowAnswers.Incompatible(step, typeof(WorkflowCallWaitResult<TSignal, TResult>)),
        }, step => new WorkflowCallAnswered<TResult>(_call.Read(step)));
    }
}
