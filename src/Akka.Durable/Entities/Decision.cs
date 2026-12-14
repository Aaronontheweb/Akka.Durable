using System.Collections.Immutable;

namespace Akka.Durable;

// The command-processing outcomes are mutually exclusive.
// Only Handled<TCommand, TEvent> can contain events and effects.
public sealed record Ignored;
public sealed record NotHandled;
public sealed record Stashed;

public sealed record ReplyEffect(object Response);

public sealed record FailEffect(string Reason);

/// <summary>A decision failed the command's waiting asker with an application reason.</summary>
public sealed class EntityRequestFailedException(string reason) : Exception(reason)
{
    public string Reason => Message;
}

// Scheduling effects are backed by Akka.Reminders: the reminder is persisted by the
// reminder subsystem and delivered back to this entity at least once. Scheduling
// runs before the journal write. Cancellation runs after it.
public sealed record ScheduleEffect(string Key, TimeSpan Delay, object Message)
{
    internal DateTimeOffset? DueAt { get; init; }
}
public sealed record ScheduleRecurringEffect(string Key, TimeSpan InitialDelay, TimeSpan Interval, object Message);
public sealed record CancelTimerEffect(string Key);

public sealed record UnstashAllEffect;
public sealed record StopEffect;
public sealed record WorkEffect(WorkItem Work);

public readonly union EntityEffect(
    ReplyEffect,
    ScheduleEffect,
    ScheduleRecurringEffect,
    CancelTimerEffect,
    UnstashAllEffect,
    WorkEffect,
    StopEffect,
    FailEffect);

/// <summary>
/// A finished decision: events to persist, then effects to run in order after the commit.
/// </summary>
/// <remarks>
/// Every fluent method returns a new immutable instance. Scheduled messages are typed as
/// <typeparamref name="TCommand"/>, so the entity can always decide on them. For C# 15 union commands,
/// scheduling also forces the union conversion at the call site rather than boxing the bare case type.
/// </remarks>
public sealed record Handled<TCommand, TEvent>(
    ImmutableArray<TEvent> Events,
    ImmutableArray<EntityEffect> Effects)
{
    /// <summary>True when an answer continuation asks for another attempt of the same work.</summary>
    public bool RetryRequested { get; internal init; }

    /// <summary>Records work with the decision. Work for one receiver runs one item at a time, in issue order.</summary>
    public Handled<TCommand, TEvent> Then(params WorkItem[] work)
    {
        ArgumentNullException.ThrowIfNull(work);
        var decision = this;
        foreach (var item in work)
        {
            ArgumentNullException.ThrowIfNull(item);
            decision = decision.Add(new WorkEffect(item));
        }
        return decision;
    }

    internal Handled<TCommand, TEvent> Add(EntityEffect effect)
    {
        // Stop ends the incarnation, so nothing can run after it.
        if (!Effects.IsDefaultOrEmpty && Effects[^1] is StopEffect)
            throw new InvalidOperationException("Stop() must be the last effect in a decision.");

        return this with { Effects = Effects.IsDefault ? [effect] : Effects.Add(effect) };
    }

    /// <summary>Appends events to persist before any effect runs.</summary>
    public Handled<TCommand, TEvent> Persist(params TEvent[] events) =>
        this with { Events = Events.IsDefault ? [.. events] : Events.AddRange(events) };

    /// <summary>
    /// Replies to the sender of the command being handled. <paramref name="request"/> fixes the reply type
    /// and is not sent anywhere: pass the command that declared the reply, even when it arrived earlier and
    /// was kept in state.
    /// </summary>
    public Handled<TCommand, TEvent> Reply<TReply>(IReplies<TCommand, TReply> request, TReply reply)
        where TReply : notnull
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(reply);
        return Add(new ReplyEffect(reply));
    }

    /// <summary>
    /// Fails the current command's waiting Ask. In OnOutcome, fails the Ask for the command that issued the work.
    /// </summary>
    /// <remarks>
    /// Like Reply, this sends to the remembered sender. With no sender, or after the asker has gone, the
    /// message goes to dead letters. Events and other effects in the decision still apply.
    /// </remarks>
    public Handled<TCommand, TEvent> Fail(string reason)
    {
        ArgumentNullException.ThrowIfNull(reason);
        return Add(new FailEffect(reason));
    }

    // Durable reminders via Akka.Reminders, scoped to this entity. Delivery is
    // at-least-once, so deciders must tolerate duplicate occurrences. Scheduling
    // with an existing key overwrites that reminder.
    /// <exception cref="ArgumentException"><paramref name="key"/> is empty or starts with <c>durable-</c>.</exception>
    public Handled<TCommand, TEvent> Schedule(
        string key,
        TimeSpan delay,
        TCommand message) =>
        Add(new ScheduleEffect(OwnKey(key), delay, message!));

    /// <exception cref="ArgumentException"><paramref name="key"/> is empty or starts with <c>durable-</c>.</exception>
    public Handled<TCommand, TEvent> Schedule(string key,
        TimeSpan initialDelay,
        TimeSpan interval,
        TCommand message) =>
        Add(new ScheduleRecurringEffect(OwnKey(key), initialDelay, interval, message!));

    /// <exception cref="ArgumentException"><paramref name="key"/> is empty or starts with <c>durable-</c>.</exception>
    public Handled<TCommand, TEvent> CancelTimer(string key) =>
        Add(new CancelTimerEffect(OwnKey(key)));

    /// <summary>The library keeps its own reminders under keys that start with <c>durable-</c>.</summary>
    private static string OwnKey(string key, [System.Runtime.CompilerServices.CallerArgumentExpression(nameof(key))] string? name = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(key, name);
        if (key.StartsWith(ReservedKeyPrefix, StringComparison.Ordinal))
            throw new ArgumentException(
                $"The timer key [{key}] starts with \"{ReservedKeyPrefix}\", which Akka.Durable keeps for its own reminders. " +
                "Choose another key.", name);
        return key;
    }

    internal const string ReservedKeyPrefix = "durable-";

    public Handled<TCommand, TEvent> UnstashAll() =>
        Add(new UnstashAllEffect());

    // Stops the current actor incarnation after preceding effects. It does not
    // delete the entity's journal, snapshots, or logical identity.
    public Handled<TCommand, TEvent> Stop() =>
        Add(new StopEffect());

    /// <summary>The union conversion as a method, for F# and other callers without implicit conversions.</summary>
    public Decision<TCommand, TEvent> ToDecision() => this;
}

public readonly union Decision<TCommand, TEvent>(Handled<TCommand, TEvent>, Ignored, NotHandled, Stashed)
{
    private Handled<TCommand, TEvent> RequireHandled() =>
        Value as Handled<TCommand, TEvent> ?? throw new InvalidOperationException(
            "Only a handled decision can add events or effects. Start it with ctx.None() or ctx.Persist(...).");

    /// <inheritdoc cref="Handled{TCommand,TEvent}.Then"/>
    public Decision<TCommand, TEvent> Then(params WorkItem[] work) => RequireHandled().Then(work);

    /// <inheritdoc cref="Handled{TCommand,TEvent}.Persist"/>
    public Decision<TCommand, TEvent> Persist(params TEvent[] events) => RequireHandled().Persist(events);

    /// <inheritdoc cref="Handled{TCommand,TEvent}.Reply{TReply}"/>
    public Decision<TCommand, TEvent> Reply<TReply>(IReplies<TCommand, TReply> request, TReply reply)
        where TReply : notnull => RequireHandled().Reply(request, reply);

    /// <inheritdoc cref="Handled{TCommand,TEvent}.Fail"/>
    public Decision<TCommand, TEvent> Fail(string reason) => RequireHandled().Fail(reason);

    /// <inheritdoc cref="Handled{TCommand,TEvent}.Schedule(string, TimeSpan, TCommand)"/>
    public Decision<TCommand, TEvent> Schedule(string key, TimeSpan delay, TCommand message) =>
        RequireHandled().Schedule(key, delay, message);

    /// <inheritdoc cref="Handled{TCommand,TEvent}.Schedule(string, TimeSpan, TimeSpan, TCommand)"/>
    public Decision<TCommand, TEvent> Schedule(string key, TimeSpan initialDelay, TimeSpan interval, TCommand message) =>
        RequireHandled().Schedule(key, initialDelay, interval, message);

    /// <inheritdoc cref="Handled{TCommand,TEvent}.CancelTimer"/>
    public Decision<TCommand, TEvent> CancelTimer(string key) => RequireHandled().CancelTimer(key);

    /// <inheritdoc cref="Handled{TCommand,TEvent}.UnstashAll"/>
    public Decision<TCommand, TEvent> UnstashAll() => RequireHandled().UnstashAll();

    /// <inheritdoc cref="Handled{TCommand,TEvent}.Stop"/>
    public Decision<TCommand, TEvent> Stop() => RequireHandled().Stop();
}

/// <summary>
/// Explicitly typed decision factories. C# deciders normally use the equivalent methods on
/// <see cref="DecisionContext{TState,TCommand,TEvent}"/>; these exist for F# and other callers.
/// </summary>
public static class Decisions
{
    public static Handled<TCommand, TEvent> Persist<TCommand, TEvent>(params TEvent[] events) =>
        new([.. events], []);

    public static Handled<TCommand, TEvent> None<TCommand, TEvent>() => new([], []);

    public static Ignored Ignore() => new();
    public static NotHandled Unhandled() => new();
    public static Stashed Stash() => new();
}
