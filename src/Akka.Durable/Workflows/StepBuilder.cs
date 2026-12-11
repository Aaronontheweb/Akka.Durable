using System.Reflection;

namespace Akka.Durable;

/// <summary>The result of handling an answer, signal or wake.</summary>
public readonly struct StepDecision
{
    internal StepDecision(StepDecisionKind kind, object? value) => (Kind, Value) = (kind, value);
    internal StepDecisionKind Kind { get; }
    internal object? Value { get; }
}

internal enum StepDecisionKind { Uninitialized, Go, Stay, Finish, Ignore }

/// <summary>The clock and decision factories for a step handler.</summary>
public readonly record struct StepContext(DateTimeOffset UtcNow)
{
    public StepDecision Go<T>(T next) where T : notnull => new(StepDecisionKind.Go, Case(next));
    public StepDecision Stay<T>(T updated) where T : notnull => new(StepDecisionKind.Stay, Case(updated));
    public StepDecision Finish<T>(T outcome) where T : notnull => new(StepDecisionKind.Finish, Case(outcome));
    public StepDecision Ignore() => new(StepDecisionKind.Ignore, null);

    private static object Case<T>(T value) where T : notnull => value switch
    {
        System.Runtime.CompilerServices.IUnion { Value: { } item } => item,
        null or System.Runtime.CompilerServices.IUnion { Value: null } =>
            throw new ArgumentException($"Expected an initialized {typeof(T)}."),
        _ => value,
    };
}

/// <summary>Declares the steps in a workflow. Declare the initial step first.</summary>
public sealed class StepBuilder<TStep, TSignal, TAnswer, TOutcome>
{
    internal List<StepRules> Steps { get; } = [];
    internal StepRules Common { get; } = new(typeof(object), null, null, false);

    internal StepBuilder() { }

    public StepBuilder<TStep, TSignal, TAnswer, TOutcome> Step<TCase>(
        Func<TCase, WorkItem>? enter = null, Func<TCase, TimeSpan>? wait = null,
        Func<StepHandlers<TCase>, StepHandlers<TCase>>? on = null, bool final = false) where TCase : notnull =>
        Add(enter is null ? null : step => [enter((TCase)step)], enter?.Method, wait, on, final);

    /// <summary>Declares a step whose entry issues several effects.</summary>
    public StepBuilder<TStep, TSignal, TAnswer, TOutcome> Step<TCase>(
        Func<TCase, IReadOnlyList<WorkItem>> enter, Func<TCase, TimeSpan>? wait = null,
        Func<StepHandlers<TCase>, StepHandlers<TCase>>? on = null, bool final = false) where TCase : notnull =>
        Add(step => enter((TCase)step), enter.Method, wait, on, final);

    private StepBuilder<TStep, TSignal, TAnswer, TOutcome> Add<TCase>(Func<object, IReadOnlyList<WorkItem>>? enter,
        MethodInfo? enterMethod, Func<TCase, TimeSpan>? wait,
        Func<StepHandlers<TCase>, StepHandlers<TCase>>? on, bool final) where TCase : notnull
    {
        var rules = new StepRules(typeof(TCase), enter, wait is null ? null : step => wait((TCase)step), final)
            { EnterMethod = enterMethod };
        on?.Invoke(new(rules));
        Steps.Add(rules);
        return this;
    }

    public StepBuilder<TStep, TSignal, TAnswer, TOutcome> InEveryStep(
        Func<StepSignalHandlers<object>, StepSignalHandlers<object>> on)
    {
        ArgumentNullException.ThrowIfNull(on);
        on(new(Common));
        return this;
    }
}

/// <summary>Declares rules for signals sent to a step.</summary>
public class StepSignalHandlers<TStep>
{
    private protected readonly StepRules Rules;
    internal StepSignalHandlers(StepRules rules) => Rules = rules;

    public StepSignalHandlers<TStep> Signal<TSignal>(Func<TStep, TSignal, StepContext, StepDecision> handle,
        Func<TStep, TSignal, StepContext, bool>? when = null)
    {
        Add(Rules.Signals, handle, when);
        return this;
    }

    public StepSignalHandlers<TStep> Ignore<TSignal>()
    {
        Ignore<TSignal>(Rules.Signals);
        return this;
    }

    private protected static void Add<TMessage>(Dictionary<Type, List<StepRule>> rules,
        Func<TStep, TMessage, StepContext, StepDecision> handle, Func<TStep, TMessage, StepContext, bool>? when)
    {
        ArgumentNullException.ThrowIfNull(handle);
        var type = typeof(TMessage);
        if (!rules.TryGetValue(type, out var handlers)) rules.Add(type, handlers = []);
        handlers.Add(new((step, message, ctx) => handle((TStep)step, (TMessage)message!, ctx),
            when is null ? null : (step, message, ctx) => when((TStep)step, (TMessage)message!, ctx), handle.Method));
    }

    private protected static void Ignore<TMessage>(Dictionary<Type, List<StepRule>> rules)
    {
        var type = typeof(TMessage);
        if (!rules.TryGetValue(type, out var handlers)) rules.Add(type, handlers = []);
        handlers.Add(new((_, _, ctx) => ctx.Ignore(), null, null));
    }
}

/// <summary>Declares how a step decides signals, work answers and its wake.</summary>
public sealed class StepHandlers<TStep> : StepSignalHandlers<TStep>
{
    internal StepHandlers(StepRules rules) : base(rules) { }

    public new StepHandlers<TStep> Signal<TSignal>(Func<TStep, TSignal, StepContext, StepDecision> handle,
        Func<TStep, TSignal, StepContext, bool>? when = null)
    {
        base.Signal(handle, when);
        return this;
    }

    public new StepHandlers<TStep> Ignore<TSignal>()
    {
        base.Ignore<TSignal>();
        return this;
    }

    public StepHandlers<TStep> Answer<TAnswer>(Func<TStep, TAnswer, StepContext, StepDecision> handle,
        Func<TStep, TAnswer, StepContext, bool>? when = null)
    {
        Add(Rules.Answers, handle, when);
        return this;
    }

    public StepHandlers<TStep> IgnoreAnswer<TAnswer>()
    {
        Ignore<TAnswer>(Rules.Answers);
        return this;
    }

    public StepHandlers<TStep> Wake(Func<TStep, StepContext, StepDecision> handle,
        Func<TStep, StepContext, bool>? when = null)
    {
        ArgumentNullException.ThrowIfNull(handle);
        Rules.Wakes.Add(new((step, _, ctx) => handle((TStep)step, ctx),
            when is null ? null : (step, _, ctx) => when((TStep)step, ctx), handle.Method));
        return this;
    }
}

internal sealed record StepRules(Type Type, Func<object, IReadOnlyList<WorkItem>>? Enter,
    Func<object, TimeSpan>? Wait, bool Final)
{
    internal MethodInfo? EnterMethod { get; init; }
    internal Dictionary<Type, List<StepRule>> Signals { get; } = [];
    internal Dictionary<Type, List<StepRule>> Answers { get; } = [];
    internal List<StepRule> Wakes { get; } = [];
}

internal sealed record StepRule(Func<object, object?, StepContext, StepDecision> Handle,
    Func<object, object?, StepContext, bool>? When, MethodInfo? Method);
