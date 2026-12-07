namespace Akka.Durable;

// The step runtime supplies its own continuation dispatcher and can resume a recorded answer.
internal interface IEntityWorkHooks<TState, TCommand, TEvent>
{
    void Validate(TState state);
    bool TryResume(TState state, IStoredWork work, out WorkCompletion completion);
    Decision<TCommand, TEvent> Continue(TState state, IStoredWork work, WorkCompletion completion,
        DecisionContext<TState, TCommand, TEvent> context);
    TState Settled(TState state, IStoredWork work);
}

internal readonly record struct WorkCompletion(WorkStage Stage, object? Answer, WorkGiveUpReason? StoredReason = null)
{
    public WorkGiveUpReason GiveUpReason => StoredReason ?? Stage switch
    {
        WorkStage.Skipped => WorkGiveUpReason.GuardRejected,
        WorkStage.Expired => WorkGiveUpReason.DeadlineExpired,
        WorkStage.GaveUp => WorkGiveUpReason.RetriesExhausted,
        _ => throw new InvalidOperationException($"Work stage {Stage} does not give up."),
    };
}

internal sealed record BeforeEntityCommit<TCommand, TEvent>(
    string Key, DateTimeOffset Due, TCommand Message, TEvent? Checkpoint = default, object? Answer = null);
