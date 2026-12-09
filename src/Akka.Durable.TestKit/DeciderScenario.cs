using System.Collections.Immutable;
using Xunit;

namespace Akka.Durable.TestKit;

/// <summary>
/// Given / When / Then harness for pure Decide and Evolve tests. No ActorSystem involved.
/// </summary>
/// <example>
/// DeciderScenario.For(Counter.Definition)
///     .Given(new Incremented(2))
///     .When(new Increment(3))
///     .ThenPersisted(new Incremented(3))
///     .ThenState(s => Assert.Equal(5, s.Count));
/// </example>
public static class DeciderScenario
{
    /// <summary>Checks the definition and starts a scenario.</summary>
    public static DeciderScenario<TState, TCommand, TEvent> For<TState, TCommand, TEvent>(
        EntityDefinition<TState, TCommand, TEvent> definition) =>
        new(definition);

    /// <summary>Checks the definition and starts a scenario. Optionally requires explicit effect manifests.</summary>
    public static DeciderScenario<TState, TCommand, TEvent> For<TState, TCommand, TEvent>(
        EntityDefinition<TState, TCommand, TEvent> definition, bool requireExplicitNames) =>
        new(definition, requireExplicitNames);
}

public sealed partial class DeciderScenario<TState, TCommand, TEvent>
{
    private readonly EntityDefinition<TState, TCommand, TEvent> _definition;
    private readonly ImmutableArray<TEvent> _history = [];
    private EntityId _entityId = new("test-entity");
    private DateTimeOffset _now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    public DeciderScenario(EntityDefinition<TState, TCommand, TEvent> definition)
        : this(definition, requireExplicitNames: true)
    {
    }

    public DeciderScenario(EntityDefinition<TState, TCommand, TEvent> definition, bool requireExplicitNames)
    {
        definition.ValidateEffects(requireExplicitNames);
        definition.ValidateIssuedEffectRegistrations();
        _definition = definition;
    }

    private DeciderScenario(DeciderScenario<TState, TCommand, TEvent> original, ImmutableArray<TEvent> history)
    {
        _definition = original._definition;
        _history = history;
        _entityId = original._entityId;
        _now = original._now;
    }

    /// <summary>Starts a new scenario with these prior events, folded through Evolve from InitialState.</summary>
    public DeciderScenario<TState, TCommand, TEvent> Given(params TEvent[] history) => new(this, [.. history]);

    public DeciderScenario<TState, TCommand, TEvent> ForEntity(EntityId entityId)
    {
        _entityId = entityId;
        return this;
    }

    public DeciderScenario<TState, TCommand, TEvent> At(DateTimeOffset utcNow)
    {
        _now = utcNow;
        return this;
    }

    /// <summary>Decides against the recovered state.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> When(TCommand command)
    {
        var (state, context) = Recover();
        return CheckDecision(state, _definition.Decide(state, command, context));
    }

    private DeciderOutcome<TState, TCommand, TEvent> CheckDecision(TState state, Decision<TCommand, TEvent> decision)
    {
        foreach (var work in decision.WorkItems())
            if (work.Request is EffectRequest issued)
                _definition.EffectFor(issued.Effect.GetType());
        return new DeciderOutcome<TState, TCommand, TEvent>(_definition, state, decision);
    }

    private (TState State, DecisionContext<TState, TCommand, TEvent> Context) Recover()
    {
        var state = _history.Aggregate(_definition.InitialState(_entityId), _definition.Evolve);
        return (state, new DecisionContext<TState, TCommand, TEvent>(_entityId, _definition.TypeName, _now));
    }
}

public sealed partial class DeciderOutcome<TState, TCommand, TEvent>(
    EntityDefinition<TState, TCommand, TEvent> definition,
    TState stateBefore,
    Decision<TCommand, TEvent> decision)
{
    public Decision<TCommand, TEvent> Decision => decision;

    public Handled<TCommand, TEvent> Handled => decision is Handled<TCommand, TEvent> handled
        ? handled
        : throw new Xunit.Sdk.XunitException($"Expected a Handled decision but got {decision.Value}");

    public ImmutableArray<EntityEffect> Effects => Handled.Effects.IsDefault ? [] : Handled.Effects;

    /// <summary>Asserts that the decision persists exactly these events in order.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> ThenPersisted(params TEvent[] expected)
    {
        Assert.Equal(expected, Handled.Events.IsDefault ? [] : Handled.Events);
        return this;
    }

    /// <summary>Asserts that the decision persists no events.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> ThenNothingPersisted() => ThenPersisted();

    /// <summary>Asserts on the state after the decision's events are evolved.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> ThenState(Action<TState> assert)
    {
        assert((Handled.Events.IsDefault ? [] : Handled.Events).Aggregate(stateBefore, definition.Evolve));
        return this;
    }

    /// <summary>Asserts that the decision sends the expected reply of the type declared by the command.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> ThenReplied<TReply>(IReplies<TCommand, TReply> command, TReply expected)
        where TReply : notnull
    {
        ArgumentNullException.ThrowIfNull(command);
        Assert.Contains<object>(expected, Effects.Select(e => e.Value).OfType<ReplyEffect>().Select(r => r.Response));
        return this;
    }

    /// <summary>
    /// Asserts the ordered types of effects, excluding replies. Check reply values with <see cref="ThenReplied{TReply}"/>.
    /// </summary>
    public DeciderOutcome<TState, TCommand, TEvent> ThenEffects(params Type[] expectedEffectTypes)
    {
        Assert.Equal(expectedEffectTypes, Effects.Select(e => e.Value).Where(value => value is not ReplyEffect)
            .Select(value => value!.GetType()));
        return this;
    }

    /// <summary>Asserts that the decision acknowledges the message without any change.</summary>
    public void ThenIgnored() => Assert.True(decision is Ignored, $"Expected Ignored but got {decision.Value}");

    /// <summary>Asserts that the decider does not handle the message.</summary>
    public void ThenUnhandled() => Assert.True(decision is NotHandled, $"Expected NotHandled but got {decision.Value}");

    /// <summary>Asserts that the decision defers the message until UnstashAll.</summary>
    public void ThenStashed() => Assert.True(decision is Stashed, $"Expected Stashed but got {decision.Value}");
}
