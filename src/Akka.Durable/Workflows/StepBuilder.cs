using System.Diagnostics.CodeAnalysis;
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
    /// <summary>Enters a step. Pass its record, or a case of the step union.</summary>
    public StepDecision Go<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] T>(T next) where T : notnull =>
        new(StepDecisionKind.Go, Case(next));

    /// <summary>Stores new data for the current step. Pass its record, or a case of the step union.</summary>
    public StepDecision Stay<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] T>(T updated) where T : notnull =>
        new(StepDecisionKind.Stay, Case(updated));

    /// <summary>Finishes the run. Pass the outcome record, or a case of the outcome union.</summary>
    public StepDecision Finish<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] T>(T outcome) where T : notnull =>
        new(StepDecisionKind.Finish, Case(outcome));

    public StepDecision Ignore() => new(StepDecisionKind.Ignore, null);

    // A C# union or an F# union case carries the record the engine stores.
    private static object Case<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] T>(T value) where T : notnull =>
        value switch
        {
            System.Runtime.CompilerServices.IUnion { Value: { } item } => item,
            null or System.Runtime.CompilerServices.IUnion { Value: null } =>
                throw new ArgumentException($"Expected an initialized {typeof(T)}."),
            _ when StepProtocol<T>.IsFSharpUnion => StepProtocol<T>.Default.Unpack(value),
            _ => value,
        };
}

/// <summary>Declares the steps in a workflow. Declare the initial step first.</summary>
public sealed class StepBuilder<TStep, TSignal, TAnswer, TOutcome>
{
    internal List<StepRules> Steps { get; } = [];
    internal StepRules Common { get; } = new(typeof(object), null, null, null, false);

    internal StepBuilder() { }

    /// <summary>Declares a step. Use enter for one work item or enterAll for several.</summary>
    public StepBuilder<TStep, TSignal, TAnswer, TOutcome> Step<TCase>(
        Func<TCase, WorkItem>? enter = null, Func<TCase, IReadOnlyList<WorkItem>>? enterAll = null,
        Func<TCase, TimeSpan>? wait = null, Func<TCase, DateTimeOffset>? wakeAt = null,
        Func<StepHandlers<TCase>, StepHandlers<TCase>>? on = null, bool final = false) where TCase : notnull
    {
        if (enter is not null && enterAll is not null)
            throw new ArgumentException($"Step<{typeof(TCase).Name}> must pass only one of enter: and enterAll:.");

        if (wait is not null && wakeAt is not null)
            throw new ArgumentException($"Step<{typeof(TCase).Name}> must pass only one of wait: and wakeAt:.");

        Func<object, IReadOnlyList<WorkItem>>? entry = null;
        if (enter is not null)
            entry = step => [enter((TCase)step)];
        else if (enterAll is not null)
            entry = step => enterAll((TCase)step);

        var rules = new StepRules(typeof(TCase), entry, wait is null ? null : step => wait((TCase)step),
            wakeAt is null ? null : step => wakeAt((TCase)step), final)
            { EnterMethod = enter?.Method ?? enterAll?.Method };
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
    Func<object, TimeSpan>? Wait, Func<object, DateTimeOffset>? WakeAt, bool Final)
{
    internal MethodInfo? EnterMethod { get; init; }
    internal Dictionary<Type, List<StepRule>> Signals { get; } = [];
    internal Dictionary<Type, List<StepRule>> Answers { get; } = [];
    internal List<StepRule> Wakes { get; } = [];
}

internal sealed record StepRule(Func<object, object?, StepContext, StepDecision> Handle,
    Func<object, object?, StepContext, bool>? When, MethodInfo? Method);
