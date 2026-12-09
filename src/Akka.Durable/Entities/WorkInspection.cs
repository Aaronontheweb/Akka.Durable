using System.Collections.Immutable;

namespace Akka.Durable;

/// <summary>Reads a decision's recorded work without an actor system.</summary>
public static class WorkInspection
{
    /// <summary>Returns the work in the order it appears in the decision.</summary>
    public static ImmutableArray<WorkItem> WorkItems<TCommand, TEvent>(this Decision<TCommand, TEvent> decision) =>
        decision.Value is Handled<TCommand, TEvent> { Effects.IsDefaultOrEmpty: false } handled
            ? [.. handled.Effects.Select(effect => effect.Value).OfType<WorkEffect>().Select(effect => effect.Work)]
            : [];

    /// <summary>Returns the work's payload and bookkeeping in the public stored-work shape.</summary>
    /// <remarks>The result uses <see cref="DateTimeOffset.UnixEpoch"/> for the issue time and has no delivery headers.</remarks>
    public static IStoredWork Inspect(this WorkItem work)
    {
        ArgumentNullException.ThrowIfNull(work);
        return WorkRuntime.Store(work, DateTimeOffset.UnixEpoch, headers: null);
    }
}
