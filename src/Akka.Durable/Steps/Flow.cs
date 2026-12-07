using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.CompilerServices;
using Akka.Actor;

namespace Akka.Durable.Steps;

/// <summary>Define a prototype step workflow, or run one handler in a table test.</summary>
public static class Flow
{
    [RequiresUnreferencedCode("Step discovery reflects over the type that declares start and its named steps.")]
    public static StepFlowDefinition<TInput, TData, TOutcome> Define<TInput, TData, TOutcome>(
        string name, Func<TInput, Transition<TData, TOutcome>> start)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(start);
        return new(name, start);
    }

    public static FlowTest<TInput, TOutcome> Test<TInput, TOutcome>(StepFlow<TInput, TOutcome> definition) =>
        new(definition);
}

/// <summary>The public input and outcome of a step workflow.</summary>
public abstract class StepFlow<TInput, TOutcome>
{
    private protected StepFlow(string name) => Name = name;

    public string Name { get; }

    public StepRunRef<TInput, TOutcome> At(ActorSystem system, WorkflowId id) =>
        new(id, system, StepHosting.Route(system, Name));

    internal abstract IStepModel Model { get; }
}

/// <summary>Configures the definition before exposing it as a StepFlow.</summary>
public sealed class StepFlowDefinition<TInput, TData, TOutcome> : StepFlow<TInput, TOutcome>
{
    private readonly Func<TInput, Transition<TData, TOutcome>> _start;
    private readonly SignalRules<TData, TOutcome> _rules;
    private readonly Lazy<IStepModel> _model;

    [RequiresUnreferencedCode("Step discovery reflects over the type that declares start and its named steps.")]
    internal StepFlowDefinition(string name, Func<TInput, Transition<TData, TOutcome>> start)
        : this(name, start, SignalRules<TData, TOutcome>.Empty,
            new(() => StepModel<TInput, TData, TOutcome>.Discover(start)))
    {
    }

    private readonly Lazy<ImmutableDictionary<MethodInfo, NamedStep<TData, TOutcome>>> _steps;

    private StepFlowDefinition(string name, Func<TInput, Transition<TData, TOutcome>> start,
        SignalRules<TData, TOutcome> rules,
        Lazy<ImmutableDictionary<MethodInfo, NamedStep<TData, TOutcome>>> steps) : base(name)
    {
        (_start, _rules, _steps) = (start, rules, steps);
        _model = new(() => new StepModel<TInput, TData, TOutcome>(name, start, steps.Value, rules));
    }

    /// <summary>Check coverage for every case of a C# signal union, including cases with no handler anywhere.</summary>
    public StepFlowDefinition<TInput, TData, TOutcome> Signals<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TSignal>() where TSignal : IUnion
    {
        var cases = typeof(TSignal).GetConstructors()
            .Select(ctor => ctor.GetParameters())
            .Where(parameters => parameters.Length == 1)
            .Select(parameters => parameters[0].ParameterType);
        return With(_rules with { Cases = _rules.Cases.Union(cases) });
    }

    public StepFlowDefinition<TInput, TData, TOutcome> InEveryStep(
        Func<StepSignals<TData, TOutcome>, StepSignals<TData, TOutcome>> configure) =>
        With(_rules with { Shared = configure(_rules.Shared) });

    public StepFlowDefinition<TInput, TData, TOutcome> IgnoreWhen<TSignal>(Func<TData, TSignal, bool> predicate) =>
        IgnoreWhen<TSignal>((data, signal, _) => predicate(data, signal));

    public StepFlowDefinition<TInput, TData, TOutcome> IgnoreWhen<TSignal>(Func<TData, TSignal, StepContext, bool> predicate) =>
        With(_rules with { Filters = _rules.Filters.Add(typeof(TSignal), (d, s, c) => predicate(d, (TSignal)s, c)) });

    /// <summary>Filter a signal in every step and place the remaining arrivals in the shared handler.</summary>
    public StepFlowDefinition<TInput, TData, TOutcome> IgnoreWhen<TSignal>(
        Func<TData, TSignal, bool> predicate, Func<TData, TSignal, Transition<TData, TOutcome>> otherwise) =>
        IgnoreWhen(predicate).InEveryStep(on => on.On(otherwise));

    internal override IStepModel Model => _model.Value;

    private StepFlowDefinition<TInput, TData, TOutcome> With(SignalRules<TData, TOutcome> rules) =>
        new(Name, _start, rules, _steps);
}

public sealed class StepSignals<TData, TOutcome>
{
    internal StepSignals(ImmutableDictionary<Type, Step<TData, TOutcome>.Handle> handlers) => Handlers = handlers;
    internal ImmutableDictionary<Type, Step<TData, TOutcome>.Handle> Handlers { get; }

    public StepSignals<TData, TOutcome> On<TSignal>(Func<TData, TSignal, StepContext, Transition<TData, TOutcome>> handler) =>
        new(Handlers.Add(typeof(TSignal), (d, s, c) => handler(d, (TSignal)s!, c)));

    public StepSignals<TData, TOutcome> On<TSignal>(Func<TData, TSignal, Transition<TData, TOutcome>> handler) =>
        On<TSignal>((data, signal, _) => handler(data, signal));

    public StepSignals<TData, TOutcome> Ignore<TSignal>() => On<TSignal>((data, _) => Go.Stay(data));
}

internal sealed record SignalRules<TData, TOutcome>(
    ImmutableHashSet<Type> Cases,
    StepSignals<TData, TOutcome> Shared,
    ImmutableDictionary<Type, Func<TData, object, StepContext, bool>> Filters)
{
    internal static readonly SignalRules<TData, TOutcome> Empty = new([], new(ImmutableDictionary<Type, Step<TData, TOutcome>.Handle>.Empty),
        ImmutableDictionary<Type, Func<TData, object, StepContext, bool>>.Empty);
}

internal sealed record NamedStep<TData, TOutcome>(string Name, Step<TData, TOutcome> Step);

internal sealed class StepModel<TInput, TData, TOutcome> : IStepModel, IStepTable<TData, TOutcome>
{
    private readonly string _name;
    private readonly Func<TInput, Transition<TData, TOutcome>> _start;
    private readonly ImmutableDictionary<MethodInfo, NamedStep<TData, TOutcome>> _methods;
    private readonly ImmutableDictionary<string, NamedStep<TData, TOutcome>> _steps;
    private readonly SignalRules<TData, TOutcome> _rules;
    private readonly ImmutableHashSet<Type> _cases;

    internal StepModel(string name, Func<TInput, Transition<TData, TOutcome>> start,
        ImmutableDictionary<MethodInfo, NamedStep<TData, TOutcome>> methods, SignalRules<TData, TOutcome> rules)
    {
        (_name, _start, _methods, _rules) = (name, start, methods, rules);
        _steps = methods.Values.ToImmutableDictionary(step => step.Name, StringComparer.Ordinal);
        _cases = rules.Cases.Union(rules.Shared.Handlers.Keys).Union(rules.Filters.Keys)
            .Union(_steps.Values.SelectMany(step => step.Step.Signals.Keys));

        foreach (var (stepName, shape) in _steps.Values)
        {
            if (shape.ServiceCall?.Policy.Attempts is not null && shape.OnGiveUp is null)
                throw new InvalidOperationException($"Flow '{name}', step '{stepName}' has a bounded policy. Add gaveUp: to Step.Call.");
            foreach (var signal in _cases)
                if (!shape.Signals.ContainsKey(signal) && !rules.Shared.Handlers.ContainsKey(signal))
                    throw new InvalidOperationException($"Flow '{name}', step '{stepName}' leaves {signal.Name} unplaced. " +
                        $"Add .On<{signal.Name}>(...) or .Ignore<{signal.Name}>() to the step, or add InEveryStep or IgnoreWhen with an otherwise: handler.");
        }

        Surface = [.. methods.Select(pair => new StepSurface(pair.Value.Name, pair.Key, pair.Value.Step.ServiceCall?.Service,
            pair.Value.Step.ServiceCall?.Method, pair.Value.Step.ServiceCall?.AnswerType))];
    }

    [RequiresUnreferencedCode("Step discovery reflects over the type that declares start and its named steps.")]
    internal static ImmutableDictionary<MethodInfo, NamedStep<TData, TOutcome>> Discover(
        Func<TInput, Transition<TData, TOutcome>> start)
    {
        var owner = start.Method.DeclaringType;
        while (owner?.IsDefined(typeof(CompilerGeneratedAttribute), inherit: false) == true)
            owner = owner.DeclaringType;
        if (owner is null)
            throw new ArgumentException("Declare start and its named static steps on the same type.", nameof(start));

        var steps = ImmutableDictionary.CreateBuilder<MethodInfo, NamedStep<TData, TOutcome>>();
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var method in owner.GetMethods(BindingFlags.Static | BindingFlags.Public |
                     BindingFlags.NonPublic | BindingFlags.DeclaredOnly)
                 .Where(method => method.ReturnType == typeof(Step<TData, TOutcome>) && !method.Name.Contains('<')))
        {
            if (method.GetParameters().Length != 0 || method.IsGenericMethod)
                throw new InvalidOperationException($"Declare {method.Name} as a named static step with no parameters.");
            var name = WorkNames.Validate(method.GetCustomAttribute<DurableAttribute>()?.Name ?? method.Name, method);
            if (!names.Add(name))
                throw new InvalidOperationException($"Step name '{name}' is used twice on {owner.Name}. Add a distinct [Durable(\"name\")] to one step.");
            var step = (Step<TData, TOutcome>?)Evaluate(name, () => WorkRuntime.Invoke(method, null, []))
                ?? throw new InvalidOperationException($"Step '{name}' must return its Step.Call or Step.WaitUntil declaration.");
            steps.Add(method, new NamedStep<TData, TOutcome>(name, step));
        }

        return steps.Count > 0 ? steps.ToImmutable() :
            throw new InvalidOperationException($"Declare at least one static step on {owner.Name}, where the start handler is declared.");
    }

    public ImmutableArray<StepSurface> Surface { get; }
    public IEnumerable<Type> PayloadTypes => _cases.Concat([typeof(TInput), typeof(TData), typeof(TOutcome)]);

    public NamedStep<TData, TOutcome> Find(Func<Step<TData, TOutcome>> step)
    {
        WorkNames.RequireNamedStatic(step, "step");
        return _methods.TryGetValue(step.Method, out var shape) ? shape :
            throw new InvalidOperationException($"Flow '{_name}' has no step for {step.Method.Name}. Declare it on the same type as start.");
    }

    private Step<TData, TOutcome> At(string name) => _steps.TryGetValue(name, out var named) ? named.Step :
        throw new InvalidOperationException($"Flow '{_name}' cannot find step '{name}'. Restore the step or its [Durable(\"{name}\")] name.");

    public void Validate(StepState state)
    {
        if (state.Step is { } name) _ = At(name);
    }

    public StepChange Start(object input) => Project(_start((TInput)input));

    public StepChange Wake(string name, object data, StepContext context) =>
        Evaluate(name, () =>
        {
            var step = At(name);
            if (step.Due is null)
                throw new InvalidOperationException("A reminder reached a step declared as a call. Restore the wait or use a new step name.");
            return Project(Answer(step, (TData)data, null, context));
        });

    public StepChange Complete(string name, object data, WorkStage stage, object? answer, StepContext context) =>
        Evaluate(name, () =>
        {
            var step = At(name);
            if (step.ServiceCall is null)
                throw new InvalidOperationException("A call reached a step declared as a wait. Restore the call or use a new step name.");
            return Project(stage == WorkStage.Acknowledged
                ? Answer(step, (TData)data, answer, context)
                : step.OnGiveUp?.Invoke((TData)data, answer, context) ?? Go.Stay((TData)data));
        });

    public StepChange Signal(string name, object data, object signal, StepContext context) =>
        Evaluate(name, () => Project(Signal(At(name), (TData)data, signal, context)));

    public Transition<TData, TOutcome> Signal(Step<TData, TOutcome> step, TData data, object signal, StepContext context)
    {
        var type = signal.GetType();
        if (!_cases.Contains(type))
            throw new ArgumentException($"Flow '{_name}' has no signal case {type.Name}. Add .On<{type.Name}>(...) or .Ignore<{type.Name}>().");
        if (_rules.Filters.TryGetValue(type, out var ignore) && ignore(data, signal, context))
            return Go.Stay(data);
        if (step.Signals.TryGetValue(type, out var handle) || _rules.Shared.Handlers.TryGetValue(type, out handle))
            return handle(data, signal, context);

        throw new InvalidOperationException($"Signal {type.Name} has no handler in flow '{_name}'.");
    }

    public Transition<TData, TOutcome> Answer(Step<TData, TOutcome> step, TData data, object? answer, StepContext context)
    {
        var expected = step.ServiceCall?.AnswerType;
        if (expected is null ? answer is not null : answer is null
                ? expected.IsValueType && Nullable.GetUnderlyingType(expected) is null
                : !expected.IsInstanceOfType(answer))
            throw new InvalidOperationException($"Expected an answer of type {expected?.Name ?? "void"}, received {answer?.GetType().Name ?? "null"}.");
        return step.OnAnswer(data, answer, context);
    }

    public bool EqualData(object before, object after) => EqualityComparer<TData>.Default.Equals((TData)before, (TData)after);

    public DateTimeOffset? Due(string step, object data, StepContext context) =>
        Evaluate(step, () => At(step).Due?.Invoke((TData)data, context));

    public WorkItem? Work(string step, object data, Guid entry)
    {
        var call = At(step).ServiceCall;
        return call is null ? null : Akka.Durable.Work<StepState, StepCommand, StepEvent>.Call(
            Evaluate(step, () => call.Bind((TData)data)), call.Policy, entry, StepState.IsAtEntry, call.AnswerType is not null);
    }

    private StepChange Project(Transition<TData, TOutcome> transition) => transition switch
    {
        MoveTransition<TData, TOutcome> move => new StepMove(Find(move.Step).Name, RequireValue(move.Data)),
        StayTransition<TData, TOutcome> stay => new StepStay(RequireValue(stay.Data)),
        FinishTransition<TData, TOutcome> finish => new StepFinish(RequireValue(finish.Outcome)),
        _ => throw new InvalidOperationException("Return Go.To, Go.Stay or Go.Finish from the step handler."),
    };

    private static TValue Evaluate<TValue>(string step, Func<TValue> evaluate)
    {
        try
        {
            return evaluate();
        }
        catch (Exception error)
        {
            throw new InvalidOperationException($"Step '{step}' failed: {error.Message}", error);
        }
    }

    private static object RequireValue(object? value) => value is null or IUnion { Value: null }
        ? throw new InvalidOperationException("Supply a non-null, initialized step value.")
        : value;
}

internal interface IStepModel
{
    ImmutableArray<StepSurface> Surface { get; }
    IEnumerable<Type> PayloadTypes { get; }
    void Validate(StepState state);
    StepChange Start(object input);
    StepChange Wake(string name, object data, StepContext context);
    StepChange Complete(string name, object data, WorkStage stage, object? answer, StepContext context);
    StepChange Signal(string name, object data, object signal, StepContext context);
    bool EqualData(object before, object after);
    DateTimeOffset? Due(string step, object data, StepContext context);
    WorkItem? Work(string step, object data, Guid entry);
}

internal interface IStepTable<TData, TOutcome>
{
    NamedStep<TData, TOutcome> Find(Func<Step<TData, TOutcome>> step);
    Transition<TData, TOutcome> Answer(Step<TData, TOutcome> step, TData data, object? answer, StepContext context);
    Transition<TData, TOutcome> Signal(Step<TData, TOutcome> step, TData data, object signal, StepContext context);
}

internal sealed record StepSurface(string Name, MethodInfo Step, Type? Service, MethodInfo? Operation, Type? Answer)
{
    internal static bool IsStepMethod(MethodInfo method) =>
        method.ReturnType.IsGenericType && method.ReturnType.GetGenericTypeDefinition() == typeof(Step<,>);
}
