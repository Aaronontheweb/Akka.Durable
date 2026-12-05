using System.Collections.Immutable;

namespace Akka.Durable;

/// <summary>Reads a decision's recorded work and drives its pure continuations without an actor system.</summary>
public static class WorkInspection
{
    /// <summary>Returns the work in the order it appears in the decision.</summary>
    public static ImmutableArray<WorkItem> WorkItems<TCommand, TEvent>(this Decision<TCommand, TEvent> decision) =>
        decision.Value is Handled<TCommand, TEvent> { Effects.IsDefaultOrEmpty: false } handled
            ? [.. handled.Effects.Select(effect => effect.Value).OfType<WorkEffect>().Select(effect => effect.Work)]
            : [];

    /// <summary>Returns the work's payload, policy, names and context in the public stored-work shape.</summary>
    /// <remarks>The result uses <see cref="DateTimeOffset.UnixEpoch"/> for the issue time and has no delivery headers.</remarks>
    public static IStoredWork Inspect(this WorkItem work)
    {
        ArgumentNullException.ThrowIfNull(work);
        return WorkRuntime.Store(work, DateTimeOffset.UnixEpoch, headers: null, remember: false);
    }

    /// <summary>Feeds a result to the answer continuation using the supplied current state and context.</summary>
    public static Decision<TCommand, TEvent> Answer<TState, TCommand, TEvent>(this WorkItem work, TState state,
        DecisionContext<TState, TCommand, TEvent> context, object? answer = null) =>
        Continue(work, state, context, isAnswer: true, answer);

    /// <summary>Feeds a give-up outcome to the continuation using the supplied current state and context.</summary>
    public static Decision<TCommand, TEvent> GiveUp<TState, TCommand, TEvent>(this WorkItem work, TState state,
        DecisionContext<TState, TCommand, TEvent> context, WorkGiveUpReason reason = WorkGiveUpReason.RetriesExhausted) =>
        Continue(work, state, context, isAnswer: false, reason);

    private static Decision<TCommand, TEvent> Continue<TState, TCommand, TEvent>(WorkItem work, TState state,
        DecisionContext<TState, TCommand, TEvent> context, bool isAnswer, object? outcome)
    {
        ArgumentNullException.ThrowIfNull(work);
        var continuations = work.Continuations;
        var method = isAnswer ? continuations.Then : continuations.GaveUp;
        if (method is null)
            throw new InvalidOperationException($"The work has no {(isAnswer ? "answer" : "give-up")} continuation.");
        if (work is not Work<TState, TCommand, TEvent>)
            throw new ArgumentException("Supply a decision context and state for the entity that issued this work.", nameof(work));

        var hasOutcome = isAnswer ? continuations.HasAnswer : continuations.GiveUpHasReason;
        if (isAnswer && hasOutcome)
        {
            var expected = method.GetParameters()[1].ParameterType;
            if (outcome is null
                    ? expected.IsValueType && Nullable.GetUnderlyingType(expected) is null
                    : !expected.IsInstanceOfType(outcome))
                throw new ArgumentException($"The answer continuation requires a value of type {expected}.", "answer");
        }
        else if (isAnswer && outcome is not null)
        {
            throw new ArgumentException("The answer continuation does not accept a result value.", "answer");
        }

        return WorkRuntime.Continue(method, state, continuations.Context, context, hasOutcome, outcome);
    }
}
