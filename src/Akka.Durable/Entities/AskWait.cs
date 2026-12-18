namespace Akka.Durable;

/// <summary>How long a call through an entity ref or a workflow run ref waits for its reply.</summary>
internal static class AskWait
{
    /// <summary>
    /// A token that can be cancelled alone ends the wait. With no such token, Akka's <c>akka.actor.ask-timeout</c>
    /// ends it, so a call does not wait forever by accident.
    /// </summary>
    public static TimeSpan? For(CancellationToken cancellationToken) =>
        cancellationToken.CanBeCanceled ? System.Threading.Timeout.InfiniteTimeSpan : null;
}
