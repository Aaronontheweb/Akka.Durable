using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;

namespace Akka.Durable;

/// <summary>The return type of a workflow's replayed async method.</summary>
[AsyncMethodBuilder(typeof(DurableMethodBuilder<>))]
public readonly struct Durable<T>
{
    private readonly DurableExecution<T> _execution;

    internal Durable(DurableExecution<T> execution) => _execution = execution;

    internal bool TryGetResult(out T result)
    {
        if (_execution is null)
            throw new InvalidOperationException("Return from an async Durable<T> workflow method.");
        _execution.Error?.Throw();
        result = _execution.Result;
        return _execution.Completed;
    }
}

internal sealed class DurableExecution<T>
{
    internal bool Completed;
    internal T Result = default!;
    internal ExceptionDispatchInfo? Error;
}

/// <summary>The compiler's builder for <see cref="Durable{T}"/> workflow methods.</summary>
public struct DurableMethodBuilder<T>
{
    private DurableExecution<T> _execution;

    public static DurableMethodBuilder<T> Create() => new() { _execution = new DurableExecution<T>() };
    public Durable<T> Task => new(_execution);

    public void Start<TStateMachine>(ref TStateMachine stateMachine) where TStateMachine : IAsyncStateMachine =>
        stateMachine.MoveNext();

    public void SetStateMachine(IAsyncStateMachine stateMachine)
    {
        // Replay starts a new state machine from the input. There is no continuation to box.
    }

    public void SetResult(T result)
    {
        _execution.Result = result;
        _execution.Completed = true;
    }

    public void SetException(Exception error) => _execution.Error = ExceptionDispatchInfo.Capture(error);

    public void AwaitOnCompleted<TAwaiter, TStateMachine>(ref TAwaiter awaiter, ref TStateMachine stateMachine)
        where TAwaiter : INotifyCompletion where TStateMachine : IAsyncStateMachine => Suspend(awaiter);

    public void AwaitUnsafeOnCompleted<TAwaiter, TStateMachine>(ref TAwaiter awaiter, ref TStateMachine stateMachine)
        where TAwaiter : ICriticalNotifyCompletion where TStateMachine : IAsyncStateMachine => Suspend(awaiter);

    private void Suspend<TAwaiter>(TAwaiter awaiter)
    {
        if (awaiter is not IDurableAwaiter durable)
        {
            var error = new InvalidOperationException($"Workflow Run cannot await {typeof(TAwaiter).Name}. " +
                "Use ctx.Call for service I/O, a durable entity Ask, or ctx.Wait(until:) for a deadline.");
            SetException(error);
            throw error;
        }
        durable.Suspend();
    }
}

internal interface IDurableAwaiter
{
    void Suspend();
}

/// <summary>An await backed by a workflow step.</summary>
public readonly struct WorkflowAwait<T> : INotifyCompletion, IDurableAwaiter
{
    private readonly T _value;
    private readonly Action? _suspend;
    private readonly Action? _onRead;

    internal WorkflowAwait(T value, Action? onRead = null) => (_value, IsCompleted, _onRead) = (value, true, onRead);
    internal WorkflowAwait(Action suspend) => (_value, _suspend) = (default!, suspend);

    public WorkflowAwait<T> GetAwaiter() => this;
    public bool IsCompleted { get; }
    public T GetResult()
    {
        if (!IsCompleted) throw InvalidAwait();
        _onRead?.Invoke();
        return _value;
    }

    internal T ReadForReplay()
    {
        if (IsCompleted) return GetResult();
        (_suspend ?? throw InvalidAwait())();
        throw new WorkflowSuspended();
    }

    internal WorkflowAwait<T> OnRead(Action onRead) => IsCompleted ? new(_value, onRead) : this;

    internal WorkflowAwait<TResult> Map<TResult>(Func<T, TResult> project) =>
        IsCompleted ? new(project(_value), _onRead) : new(_suspend ?? throw InvalidAwait());

    public void OnCompleted(Action continuation) => throw InvalidAwait();
    void IDurableAwaiter.Suspend() => (_suspend ?? throw InvalidAwait())();

    private static InvalidOperationException InvalidAwait() =>
        new("Await this workflow operation inside an async Durable<T> Run method.");
}
