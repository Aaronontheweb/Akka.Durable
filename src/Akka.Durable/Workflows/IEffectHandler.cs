namespace Akka.Durable;

/// <summary>Runs work issued by the workflow engine and returns a workflow fact.</summary>
public interface IEffectHandler<in TEffect, TOutcome> where TEffect : notnull
{
    /// <summary>Runs the effect once.</summary>
    /// <param name="effect">The effect.</param>
    /// <param name="delivery">The effect's stable id and the number of this attempt.</param>
    /// <param name="cancellationToken">Cancelled when the attempt runs past its time limit, or the host stops.</param>
    Task<TOutcome> HandleAsync(TEffect effect, EffectDelivery delivery, CancellationToken cancellationToken);
}

/// <summary>The stable id of one effect.</summary>
/// <param name="Value">
/// The id as text. For a workflow's work: <c>"{workflow type}/{workflow id}/{entry}.{position}"</c>, for
/// example <c>"checkouts/c-9/52.0"</c>. Pass it as an idempotency key to a service that accepts one.
/// </param>
/// <param name="Sequence">
/// The entry, which grows each time the workflow enters a state. Two pieces of work of
/// one state share it.
/// </param>
public readonly record struct EffectId(string Value, long Sequence)
{
    public override string ToString() => Value;
}

/// <summary>What a handler knows about the effect it runs.</summary>
/// <param name="Id">The effect's id. It is the same on every attempt, and after a restart, a snapshot or a shard move.</param>
/// <param name="Attempt">The number of this attempt, starting at 1.</param>
/// <remarks>
/// A new <c>Execute</c> is a new effect with a new id, even when it carries the same data. To ask again "with the same
/// key", put a key of your domain in the effect.
/// </remarks>
public readonly record struct EffectDelivery(EffectId Id, int Attempt);
