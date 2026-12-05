using System.Collections.Immutable;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable;

/// <summary>
/// Name of a workflow type. It is also the name of the entity type that hosts the workflow, so it names
/// the shard region and starts every persistence id.
/// </summary>
public readonly record struct WorkflowTypeName(string Value);

/// <summary>Why a piece of work got no answer.</summary>
public enum GaveUpReason
{
    /// <summary>
    /// The handler threw, or answered with nothing, or no handler is registered for the effect. For a send: the entity
    /// type is not hosted, or the send failed.
    /// </summary>
    Failed = 0,

    /// <summary>
    /// The handler, or the entity a command was sent to, did not answer within
    /// <see cref="EntityOptions.WorkTimeout"/>.
    /// </summary>
    TimedOut = 1,

    /// <summary>
    /// The process stopped, or the workflow or entity restarted, after the work was issued and before its answer
    /// was journaled. The work may have run, may have run in part, or may not have run. Without a retry policy it is
    /// not run again.
    /// </summary>
    Interrupted = 2,

    /// <summary>
    /// The handler's retry policy ran out before an attempt was acknowledged. <see cref="WorkGaveUp.Error"/> holds the
    /// last failure, and <see cref="WorkGaveUp.Attempts"/> the number of attempts.
    /// </summary>
    RetriesExhausted = 3,
}

/// <summary>
/// The notice that a piece of work got no answer. A workflow's <c>GaveUp</c> function turns it into one of the
/// workflow's own facts. An entity's <see cref="EntityDefinition{TState,TCommand,TEvent}.GaveUp"/> function turns it
/// into one of the entity's commands.
/// </summary>
/// <param name="Work">The effect record that was issued.</param>
/// <param name="Reason">Why there is no answer.</param>
/// <param name="Error">The failure's message, when there was one.</param>
/// <param name="Attempts">How many attempts were made: 1 without a retry policy.</param>
/// <remarks>
/// No answer does not mean the work did not happen: a charge can go through and its reply be lost. Work is
/// not issued again on its own, unless its handler has a retry policy, so <c>Decide</c> chooses: ask again with the same key, look the result up, wait
/// for the service to report it, or ask a person.
/// </remarks>
public sealed record WorkGaveUp(object Work, GaveUpReason Reason, string? Error = null, int Attempts = 1)
{
    /// <summary>
    /// The name of the effect type, for a message or a log line. For a send to an entity, the name of the
    /// command's type.
    /// </summary>
    public string What => Work is SendEffect send ? send.Command.GetType().Name : Work.GetType().Name;
}

/// <summary>The request to stop a workflow. The definition's <c>Cancel</c> function turns it into a fact.</summary>
/// <param name="Reason">Why the workflow should stop.</param>
/// <param name="By">
/// Who or what asked for the cancel. Use an id, such as a user id or a service name, not a person's name or
/// e-mail address, because the value goes into the journal and the log.
/// </param>
public sealed record CancelRequest(string Reason, string By);

/// <summary>
/// A finite process that survives restarts: it starts once, moves through the author's states, and ends
/// once with an outcome.
/// </summary>
/// <param name="TypeName">The workflow type's name.</param>
/// <param name="InitialState">The state a new workflow begins in.</param>
/// <param name="Work">
/// The work a state needs. A pure function of the state: it is called again whenever the library needs to
/// know what a state's work is, so it must give the same answer every time.
/// </param>
/// <param name="Decide">What a fact means in a state. One table for everything that arrives.</param>
/// <param name="Cancel">
/// The fact a cancel arrives as. The table decides what a cancel means in each state.
/// </param>
/// <param name="GaveUp">The fact that says a piece of work got no answer.</param>
/// <param name="Options">
/// The settings of the entity type that hosts the workflow: shards, idle passivation, persistence id and plugins.
/// <see cref="EntityOptions.WorkTimeout"/> is the time one attempt at a piece of work may take. After that its
/// result counts as unknown and the workflow receives the give-up fact.
/// </param>
/// <typeparam name="TInput">The record the workflow starts with. Available in every state.</typeparam>
/// <typeparam name="TState">The states, typically a union of records.</typeparam>
/// <typeparam name="TFact">Everything that can arrive, typically a union. Facts are what the journal records.</typeparam>
/// <typeparam name="TOutcome">The ways the workflow can end, typically a union.</typeparam>
/// <remarks>
/// <para>Work is issued once. When a piece of work gets no answer, because its handler failed, ran out of
/// time, or the workflow restarted in the middle, the library does not issue it again. It sends the fact
/// that <paramref name="GaveUp"/> names and the table decides.</para>
/// <para>Work whose handler was registered with a retry policy (<c>AddWorkflowEffectHandler&lt;…&gt;(Retry.Backoff(…))</c>) is
/// attempted again after a failure, a time-out or a restart, on the policy's schedule. Each attempt after the first is
/// journaled before it runs, and the wait is a date in the workflow's reminder. Between two attempts nothing is in
/// flight. A move to another state ends the retries. When a limited policy runs out, the workflow receives the give-up
/// fact with <see cref="GaveUpReason.RetriesExhausted"/>.</para>
/// <para>Facts can also come from outside: a ref's <c>Notify</c> and <c>Cancel</c>, or a message of a type
/// named by <see cref="Accepts{TMessage}"/>. A fact from outside is journaled before the caller gets its
/// reply. While the work of the current state is in flight, it is held. When the work settles, the work's
/// own fact is decided first, then each held fact in the order it arrived, and only then is the work of the
/// state that follows issued.</para>
/// <para>A state can also wait for a point in time with <c>ctx.Timer</c>. A wait is not work: it holds nothing,
/// it never gives up, and it can last months. One durable reminder for each workflow wakes it when a timer is
/// due, and also when work was interrupted by a crash, so the give-up fact arrives without another message.
/// The decision is journaled first; the reminder is stored next, before any work is issued or reply sent.
/// When it cannot be stored, no work is issued; recovery stores it again.</para>
/// <para>The workflow is hosted as a durable entity. All four types need a serializer, like an entity's
/// state, command and event types.</para>
/// </remarks>
public sealed record WorkflowDefinition<TInput, TState, TFact, TOutcome>(
    WorkflowTypeName TypeName,
    Func<TInput, TState> InitialState,
    Func<TState, WorkContext<TInput, TFact>, WorkList<TFact>> Work,
    Func<TState, TFact, DecideContext<TInput, TState, TOutcome>, Transition<TState, TOutcome>> Decide,
    Func<CancelRequest, TFact> Cancel,
    Func<WorkGaveUp, TFact> GaveUp,
    EntityOptions? Options = null)
    where TInput : notnull
    where TState : notnull
    where TFact : notnull
    where TOutcome : notnull
{
    /// <summary>Builds work that starts this workflow at the given id.</summary>
    public WorkItem Start(WorkflowId id, TInput input)
    {
        ArgumentNullException.ThrowIfNull(input);
        return new TargetWork(new StartRequest(TypeName, id, input, typeof(TInput)), Retry.Default);
    }

    /// <summary>Addresses a workflow of this type for a durable signal.</summary>
    public WorkflowTarget<TFact> Of(WorkflowId id) => new(TypeName, id);

    internal ImmutableDictionary<Type, Func<object, TFact>> Accepted { get; init; } =
        ImmutableDictionary<Type, Func<object, TFact>>.Empty;

    /// <summary>
    /// Declares how a message of another type becomes one of this workflow's facts. An existing actor can
    /// then send its own message type to the workflow's address. It gets no reply.
    /// </summary>
    public WorkflowDefinition<TInput, TState, TFact, TOutcome> Accepts<TMessage>(Func<TMessage, TFact> wrap)
        where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(wrap);
        return this with { Accepted = Accepted.SetItem(typeof(TMessage), message => wrap((TMessage)message)) };
    }
}

/// <summary>
/// One thing a state needs: work (<see cref="ExecuteWork{TFact}"/>) or a wait for a point in time
/// (<see cref="TimerWork{TFact}"/>). Build it with <see cref="WorkContext{TInput,TFact}"/>.
/// </summary>
/// <remarks>
/// <para>Work and a wait are different. Work is a call to a service. It holds facts from outside while it has
/// no answer, and it gives up after <see cref="EntityOptions.WorkTimeout"/>.</para>
/// <para>A wait holds nothing: a fact from outside is decided at once. It can last months and it never gives
/// up. A timer is decided when it is due and the workflow is at rest. One that comes due while work is in flight
/// is decided when the work settles, if the workflow is still in that state. A timer belongs to its state: once
/// the workflow leaves the state, the timer never fires.</para>
/// </remarks>
public abstract record Work<TFact>
{
    private protected Work()
    {
    }

    // Only the library derives from Work: a type outside it cannot override an internal abstract member.
    internal abstract bool IsWait { get; }

    public static implicit operator WorkList<TFact>(Work<TFact> work) => new([work]);

    /// <summary>
    /// The implicit conversion to a work list as a method, for F# and other callers without implicit
    /// conversions.
    /// </summary>
    public WorkList<TFact> ToWorkList() => this;
}

/// <summary>
/// A call to the <see cref="IEffectHandler{TEffect,TOutcome}"/> registered for the effect's type, or a command
/// sent to a durable entity (a <see cref="SendEffect"/>). Its result is one of the workflow's facts.
/// </summary>
/// <remarks>The effect is plain data: assert on it, log it. Two pieces of work are equal when their effects are.</remarks>
public sealed record ExecuteWork<TFact> : Work<TFact>
{
    internal ExecuteWork(object effect) => Effect = effect;

    /// <summary>The effect the handler receives. For a send, the <see cref="SendEffect"/> that names the entity and the command.</summary>
    public object Effect { get; }

    internal override bool IsWait => false;

    // Bound when the work is built, where TEffect is known, so no reflection is needed to find the handler.
    internal Func<IServiceProvider, EffectDelivery, Func<CancellationToken, Task<TFact>>>? Resolve { get; init; }

    // The effect type the handler is registered for, which finds its retry policy. Null for a send to an entity.
    internal Type? EffectType { get; init; }

    public bool Equals(ExecuteWork<TFact>? other) => other is not null && Equals(Effect, other.Effect);

    public override int GetHashCode() => Effect.GetHashCode();
}

/// <summary>
/// A wait for a point in time. When it is due, the workflow receives <see cref="Fact"/>.
/// </summary>
/// <remarks>
/// <para>The point in time is a duration counted from when the state was entered (<see cref="After"/>), or a
/// date (<see cref="At"/>). Two timers are equal when their rule and their fact are equal.</para>
/// <para>A timer is kept by a durable reminder, so it fires after a restart too. When the workflow leaves the
/// state, the timer is gone. <c>Stay</c> keeps the state, so its timers stay armed.</para>
/// </remarks>
public sealed record TimerWork<TFact> : Work<TFact>
{
    internal TimerWork(TimeSpan? after, DateTimeOffset? at, TFact fact, DateTimeOffset due)
    {
        After = after;
        At = at;
        Fact = fact;
        Due = due;
    }

    /// <summary>The wait, counted from when the state was entered. Null for a timer given as a date.</summary>
    public TimeSpan? After { get; }

    /// <summary>The date the timer is due. Null for a timer given as a duration.</summary>
    public DateTimeOffset? At { get; }

    /// <summary>The fact the workflow receives when the timer is due.</summary>
    public TFact Fact { get; }

    /// <summary>When the timer is due.</summary>
    public DateTimeOffset Due { get; }

    internal override bool IsWait => true;

    public bool Equals(TimerWork<TFact>? other) =>
        other is not null && After == other.After && At == other.At
        && EqualityComparer<TFact>.Default.Equals(Fact, other.Fact);

    public override int GetHashCode() => HashCode.Combine(After, At, Fact);
}

/// <summary>What a state needs. Empty for a state that waits only for facts from outside.</summary>
public sealed record WorkList<TFact>(ImmutableArray<Work<TFact>> Items)
{
    public static readonly WorkList<TFact> Nothing = new([]);

    public bool Equals(WorkList<TFact>? other) => other is not null && Items.SequenceEqual(other.Items);

    public override int GetHashCode() => Items.Length;
}

/// <summary>
/// What <c>Work</c> may read, plus builders for work. It has no clock: a state's work must be the same every
/// time it is asked for. A timer's duration is counted from <see cref="EnteredAt"/>, which is journaled.
/// </summary>
/// <param name="Id">The workflow's id.</param>
/// <param name="Input">The record the workflow started with.</param>
/// <param name="EnteredAt">When the workflow entered the state. Journaled, so it does not change.</param>
public readonly record struct WorkContext<TInput, TFact>(WorkflowId Id, TInput Input, DateTimeOffset EnteredAt)
{
    /// <summary>
    /// A call to the <see cref="IEffectHandler{TEffect,TOutcome}"/> registered for <typeparamref name="TEffect"/>
    /// with the workflow's fact type as its outcome. Build the effect from the state and the input only.
    /// </summary>
    /// <remarks>
    /// <para>Work holds facts from outside while it has no answer. They are decided after the work's own fact.</para>
    /// <para>The handler's registration decides how often it is attempted: once without a retry policy, on the
    /// policy's schedule with one. The handler gets the same <see cref="EffectDelivery.Id"/> on every attempt.</para>
    /// </remarks>
    public ExecuteWork<TFact> Execute<TEffect>(TEffect effect) where TEffect : notnull
    {
        ArgumentNullException.ThrowIfNull(effect);
        return new ExecuteWork<TFact>(effect)
        {
            Resolve = (services, delivery) => WorkHandlers.Resolve<TEffect, TFact>(services, effect, delivery),
            EffectType = typeof(TEffect),
        };
    }

    /// <summary>
    /// Sends <paramref name="command"/> to the durable entity <paramref name="target"/>. Its reply becomes one of
    /// the workflow's facts through <paramref name="then"/>. The entity type is found by the command's protocol.
    /// </summary>
    /// <remarks>
    /// <para>This is work like <see cref="Execute{TEffect}"/>, with no effect handler to write. The command is sent
    /// once. When the entity does not reply in the time limit for work, or its entity type is not hosted, the
    /// workflow receives the give-up fact.</para>
    /// <para>When <paramref name="then"/> throws, or returns no fact, the work fails and the workflow receives the
    /// give-up fact. The entity has applied the command by then.</para>
    /// <para>After a give-up the command may have been applied, so the entity must answer a repeated command
    /// safely. Two sends are equal when their target and command are equal.</para>
    /// </remarks>
    public ExecuteWork<TFact> Send<TCommand, TReply>(
        EntityId target, IReplies<TCommand, TReply> command, Func<TReply, TFact> then)
        where TReply : notnull
    {
        ArgumentNullException.ThrowIfNull(command);
        ArgumentNullException.ThrowIfNull(then);
        return new ExecuteWork<TFact>(new SendEffect(typeof(TCommand), target, command))
        {
            Resolve = (services, _) => async ct =>
                then(await WorkHandlers.Entity<TCommand>(services, target, command).Ask(command, ct)),
        };
    }

    /// <summary>
    /// A wait that ends <paramref name="after"/> the workflow entered the state. Then the workflow receives
    /// <paramref name="fact"/>.
    /// </summary>
    /// <remarks>
    /// A wait is not work. It holds nothing: a fact from outside is decided at once. It never gives up.
    /// <c>Again</c> keeps the time the state was entered, so a duration that has passed is due again at once.
    /// </remarks>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="after"/> is not positive.</exception>
    public TimerWork<TFact> Timer(TimeSpan after, TFact fact)
    {
        if (after <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(after), after, "A timer's duration must be positive.");
        ArgumentNullException.ThrowIfNull(fact);
        return new TimerWork<TFact>(after, at: null, fact, EnteredAt + after);
    }

    /// <summary>A wait that ends at <paramref name="at"/>. Then the workflow receives <paramref name="fact"/>.</summary>
    /// <remarks>
    /// A wait is not work. It holds nothing: a fact from outside is decided at once. It never gives up.
    /// A date that has passed is due at once.
    /// </remarks>
    public TimerWork<TFact> Timer(DateTimeOffset at, TFact fact)
    {
        ArgumentNullException.ThrowIfNull(fact);
        return new TimerWork<TFact>(after: null, at, fact, at);
    }

    /// <summary>Several things in one state: work, timers, or both. Positions follow the order given.</summary>
    public WorkList<TFact> All(params Work<TFact>[] work)
    {
        ArgumentNullException.ThrowIfNull(work);
        foreach (var item in work)
            ArgumentNullException.ThrowIfNull(item, nameof(work));
        return new WorkList<TFact>([.. work]);
    }

    /// <summary>For a state that has no work: it waits for facts from outside.</summary>
    public WorkList<TFact> Nothing() => WorkList<TFact>.Nothing;
}

/// <summary>What <c>Decide</c> may read, plus builders for transitions.</summary>
/// <param name="Id">The workflow's id.</param>
/// <param name="Input">The record the workflow started with.</param>
/// <param name="Now">The current time. A decision is journaled, so it may depend on the time.</param>
/// <param name="EnteredAt">When the workflow entered the current state.</param>
public readonly record struct DecideContext<TInput, TState, TOutcome>(
    WorkflowId Id,
    TInput Input,
    DateTimeOffset Now,
    DateTimeOffset EnteredAt)
{
    /// <summary>Move to a state and issue its work.</summary>
    public Transition<TState, TOutcome> Next(TState state) => new NextTransition<TState>(state);

    /// <summary>End the workflow with an outcome.</summary>
    public Transition<TState, TOutcome> Finish(TOutcome outcome) => new FinishTransition<TOutcome>(outcome);

    /// <summary>Nothing changes. For a duplicate, or a fact that no longer matters.</summary>
    public Transition<TState, TOutcome> Stay() => new StayTransition();

    /// <summary>Keep the state and issue its work again at once. The deliberate way to repeat work.</summary>
    public Transition<TState, TOutcome> Again() => new AgainTransition();

    /// <summary>
    /// Keep the state and issue its work again once <paramref name="after"/> has passed. The wait is a date in the
    /// workflow's reminder, so it survives a restart, and a passivated workflow is woken for it.
    /// </summary>
    /// <remarks>
    /// <para>Until the work is issued, nothing is in flight: a fact from outside, a cancel or a timer is decided at
    /// once, and a move to another state drops the repeat. The state's timers do not move: they are still counted
    /// from when the state was entered.</para>
    /// <para>Use it to ask a service again that is not ready yet. A schedule of your domain, such as a reminder after
    /// 7 days and another after 14, belongs in states and timers.</para>
    /// </remarks>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="after"/> is not positive.</exception>
    public Transition<TState, TOutcome> Again(TimeSpan after)
    {
        if (after <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(after), after, "The delay of Again must be positive.");
        return new AgainTransition(after);
    }

    /// <summary>
    /// For a pair of state and fact that should not happen. The fact is journaled and a warning is logged;
    /// the state does not change.
    /// </summary>
    public Transition<TState, TOutcome> Unexpected() => new UnexpectedTransition();
}

public sealed record NextTransition<TState>(TState State);
public sealed record FinishTransition<TOutcome>(TOutcome Outcome);
public sealed record StayTransition;
/// <param name="After">Null: the work is issued again at once. Otherwise it is issued again after this delay.</param>
public sealed record AgainTransition(TimeSpan? After = null);
public sealed record UnexpectedTransition;

/// <summary>What a decision does to the workflow. Build one with <see cref="DecideContext{TInput,TState,TOutcome}"/>.</summary>
public readonly union Transition<TState, TOutcome>(
    NextTransition<TState>,
    FinishTransition<TOutcome>,
    StayTransition,
    AgainTransition,
    UnexpectedTransition);

/// <summary>
/// No effect handler is registered for an effect. A deployment mistake, not a failure of the handler, so the logging
/// site tells it apart by type and says it loudly.
/// </summary>
/// <param name="effectType">The effect's type.</param>
/// <param name="outcomeType">The answer the caller expects: the entity's command type, or the workflow's fact type.</param>
internal sealed class MissingEffectHandlerException(Type effectType, Type outcomeType) : InvalidOperationException(
    $"No effect handler is registered for {effectType.Name}. Register one at startup with " +
    $"services.{Registration(effectType, outcomeType)}.")
{
    internal string EffectType { get; } = effectType.Name;
    internal string HandlerInterface { get; } = Registration(effectType, outcomeType);

    private static string Registration(Type effect, Type outcome) =>
        $"AddWorkflowEffectHandler<{effect.Name}, {outcome.Name}, YourHandler>()";
}

internal static class WorkHandlers
{
    /// <summary>
    /// Returns a call to the handler registered for <typeparamref name="TEffect"/>. A missing handler is not a
    /// crash: the call fails, and the workflow receives the give-up fact like any other work without an answer.
    /// </summary>
    internal static Func<CancellationToken, Task<TFact>> Resolve<TEffect, TFact>(
        IServiceProvider services, TEffect effect, EffectDelivery delivery)
        where TEffect : notnull
    {
        var handler = services.GetService<IEffectHandler<TEffect, TFact>>();
        if (handler is null)
            return _ => Task.FromException<TFact>(new MissingEffectHandlerException(typeof(TEffect), typeof(TFact)));

        return ct => handler.HandleAsync(effect, delivery, ct);
    }

    /// <summary>
    /// The ref a workflow's <c>Send</c> goes through. Called when the work runs, so an entity type that is not
    /// hosted makes the work fail, and the workflow receives the give-up fact.
    /// </summary>
    internal static IEntityRef<TCommand> Entity<TCommand>(IServiceProvider services, EntityId target, object command)
    {
        try
        {
            return services.GetRequiredService<IEntityRefs<TCommand>>().Get(target);
        }
        catch (MissingActorRegistryEntryException error)
        {
            throw new InvalidOperationException(
                $"No durable entity type with the command protocol {typeof(TCommand)} is hosted in this ActorSystem, " +
                $"so the workflow cannot send {command.GetType().Name} to [{target.Value}]. Host that entity type " +
                "with WithDurableEntity.", error);
        }
    }
}
