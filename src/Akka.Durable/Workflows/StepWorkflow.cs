using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.CompilerServices;
using Akka.Actor;

namespace Akka.Durable;

/// <summary>A stable name for a step workflow.</summary>
public readonly record struct WorkflowName(string Value);

/// <summary>Use for a workflow that has no signals or no work answers.</summary>
public sealed class NoMessage
{
    private NoMessage() { }
}

/// <summary>A workflow whose current step is a record.</summary>
public sealed class StepWorkflow<
    [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TStep,
    [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TSignal,
    [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TAnswer,
    [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TOutcome>
    where TStep : notnull where TSignal : notnull where TAnswer : notnull where TOutcome : notnull
{
    private readonly StepProtocol<TStep> _steps;
    private readonly StepProtocol<TSignal> _signals;
    private readonly StepProtocol<TOutcome> _outcomes;
    private readonly StepProtocol<TAnswer> _answers;

    public StepWorkflow(WorkflowName name, Func<StepBuilder<TStep, TSignal, TAnswer, TOutcome>,
        StepBuilder<TStep, TSignal, TAnswer, TOutcome>> steps,
        Func<EffectBuilder<TStep, TAnswer>, EffectBuilder<TStep, TAnswer>>? effects = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name.Value);
        ArgumentNullException.ThrowIfNull(steps);
        Name = name;
        (_steps, _signals, _answers, _outcomes) = (StepProtocol<TStep>.Default, StepProtocol<TSignal>.Default,
            StepProtocol<TAnswer>.Default, StepProtocol<TOutcome>.Default);
        var configured = steps(new());
        var registrations = effects?.Invoke(new(new EntityTypeName(name.Value))).Effects ??
            ImmutableDictionary<Type, EffectRegistration<TStep>>.Empty;
        Engine = new StepEngine(name, configured.Steps, configured.Common,
            _steps.Cases, _signals.Cases, _answers.Cases, _outcomes.Cases,
            registrations.Keys, value => _answers.Unpack((TAnswer)value));
        Effects = registrations.ToImmutableDictionary(entry => entry.Key, entry => Adapt(entry.Value));
    }

    public WorkflowName Name { get; }

    public IEnumerable<RegisteredEffect> RegisteredEffects => Effects.Values.Select(effect => effect.Inspect());

    /// <summary>Finds the registration for the exact effect type, or returns null if it is absent.</summary>
    public RegisteredEffect? FindRegisteredEffect<TEffect>() where TEffect : notnull =>
        Effects.GetValueOrDefault(typeof(TEffect))?.Inspect();

    /// <summary>Finds the registration for the exact effect type, or returns null if it is absent.</summary>
    /// <remarks>Use this overload when the type is known only at run time, such as the type of an issued effect.</remarks>
    public RegisteredEffect? FindRegisteredEffect(Type effectType)
    {
        ArgumentNullException.ThrowIfNull(effectType);
        return Effects.GetValueOrDefault(effectType)?.Inspect();
    }

    public WorkflowTarget<TSignal> Of(WorkflowId id) =>
        new(Name, id, _signals.Unpack);

    public StepWorkflowRunRef<TStep, TSignal, TOutcome> Ref(ActorSystem system, WorkflowId id)
    {
        var route = WorkTargetRoute.Get(system, workflow: true, Name.Value);
        if (route.Step is null || route.Input != typeof(TStep) || route.Protocol != typeof(TSignal) || route.Outcome != typeof(TOutcome))
            throw new InvalidOperationException($"Workflow '{Name.Value}' is hosted with a different protocol.");
        return new(id, system, route, StepCase, SignalCase, _steps.Pack, _outcomes.Pack);
    }

    public WorkItem Start(WorkflowId id, TStep input) => new TargetWork(Request(id, input), Retry.Default);

    public WorkflowEffectStart<TOutcome> StartWithOutcome(WorkflowId id, TStep input) => new(Request(id, input));

    private StartRequest Request(WorkflowId id, TStep input)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id.Value);
        return new(Name, id, StepCase(input));
    }

    internal StepEngine Engine { get; }
    internal ImmutableDictionary<Type, EffectRegistration<StepRunState>> Effects { get; }
    internal object StepCase(TStep step) => _steps.Unpack(step);
    internal object SignalCase(TSignal signal) => _signals.Unpack(signal);
    internal object AnswerCase(TAnswer answer) => _answers.Unpack(answer);
    internal object OutcomeCase(TOutcome outcome) => _outcomes.Unpack(outcome);
    internal object PackOutcome(object outcome) => _outcomes.Pack(outcome);

    internal void Validate(IServiceProvider? services, Func<Type, string?> manifest)
    {
        var problems = Engine.FindProblems(Effects, services, manifest).Distinct().Order(StringComparer.Ordinal).ToArray();
        if (problems.Length > 0)
            throw new InvalidOperationException($"Step workflow [{Name.Value}] is invalid." + Environment.NewLine +
                string.Join(Environment.NewLine, problems.Select(problem => "  " + problem)));
    }

    private EffectRegistration<StepRunState> Adapt(EffectRegistration<TStep> registration)
    {
        var guard = registration.Guard;
        return new(registration.EffectType, registration.ServiceType, registration.Invoke, registration.Answer,
            registration.GaveUp, registration.Retry,
            guard is null ? null : (state, effect) => guard(_steps.Pack(state.Step!), effect),
            registration.Deadline)
        {
            ResultType = registration.ResultType,
            Start = registration.Start,
            OutcomeMappers = registration.OutcomeMappers,
        };
    }
}

internal sealed record StepProtocol<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] T>(
    IReadOnlyList<Type> Cases, Func<T, object> Unpack, Func<object, T> Pack) where T : notnull
{
    private static readonly Lazy<StepProtocol<T>> Protocol = new(Create);

    internal static StepProtocol<T> Default => Protocol.Value;

    internal static bool IsFSharpUnion { get; } = Mapping(typeof(T), SumType) is not null;

    private static StepProtocol<T> Create() =>
        IsFSharpUnion
            ? FSharpUnion()
            : new(CaseTypes(), Unwrap, ReplyCommand<T>.ConvertCase);

    private const int SumType = FSharpMetadata.SumType, RecordType = FSharpMetadata.RecordType,
        Field = FSharpMetadata.Field, UnionCase = FSharpMetadata.UnionCase;

    private static CustomAttributeData? Mapping(MemberInfo member, int kind) => FSharpMetadata.Mapping(member, kind);

    private static StepProtocol<T> FSharpUnion()
    {
        if (!RuntimeFeature.IsDynamicCodeSupported)
            throw new PlatformNotSupportedException("Step workflow F# union protocols require the standard .NET runtime.");

        var cases = new Dictionary<int, Type>();
        foreach (var factory in typeof(T).GetMethods(BindingFlags.Public | BindingFlags.Static))
        {
            if (Mapping(factory, UnionCase) is not { } mapping) continue;
            if (factory.GetParameters() is not [{ ParameterType: var type }] || Mapping(type, RecordType) is null)
            {
                var name = factory.Name[(factory.Name.StartsWith("get_", StringComparison.Ordinal) ? "get_".Length : "New".Length)..];
                throw new ArgumentException($"Step workflow union case {name} must carry one record.", "protocol");
            }
            cases.Add((int)mapping.ConstructorArguments[1].Value!, type);
        }

        if (cases.Count == 0)
            throw new ArgumentException($"Step workflow union {typeof(T)} must expose its cases publicly.", "protocol");
        if (cases.Values.Distinct().Count() != cases.Count)
            throw new ArgumentException("Each step workflow union case must carry a different record type.", "protocol");

        var tag = typeof(T).GetMethod("get_Tag", Type.EmptyTypes)!;
        var fields = new ConcurrentDictionary<int, PropertyInfo>();
        return new(cases.Values.ToArray(), input =>
        {
            if (input is null) throw new ArgumentException($"Expected an initialized {typeof(T)}.");
            var variant = (int)tag.Invoke(input, null)!;
            var field = fields.GetOrAdd(variant, key => FindFSharpField(input, key));
            return field.GetValue(input) ?? throw new ArgumentException($"Expected an initialized {typeof(T)}.");
        }, ReplyCommand<T>.ConvertCase);
    }

    // slopwatch-ignore: SW002 F# union case reflection requires preserved compiler metadata on the standard runtime.
    [UnconditionalSuppressMessage("Trimming", "IL2075", Justification = "This standard-runtime path requires preserved F# case metadata.")]
    private static PropertyInfo FindFSharpField(T input, int tag) =>
        input.GetType().GetProperties().SingleOrDefault(property =>
            Mapping(property, Field) is { ConstructorArguments: [_, { Value: int variant }, _] } && variant == tag)
        ?? throw new InvalidOperationException($"Cannot read the payload of step workflow union {typeof(T)}. Preserve its case metadata.");

    private static Type[] CaseTypes()
    {
        if (typeof(T) == typeof(NoMessage)) return [];
        if (!typeof(IUnion).IsAssignableFrom(typeof(T))) return [typeof(T)];

        // The compiler emits a public conversion for each case. Read the protocol, not the step implementations.
        return typeof(T).GetConstructors().Cast<MethodBase>()
            .Concat(typeof(T).GetMethods(BindingFlags.Public | BindingFlags.Static)
                .Where(method => method.ReturnType == typeof(T) && method.Name == "op_Implicit"))
            .Select(method => method.GetParameters())
            .Where(parameters => parameters.Length == 1)
            .Select(parameters => parameters[0].ParameterType)
            .Where(type => type != typeof(T) && ReplyCommand<T>.CanConvert(type))
            .Distinct().ToArray();
    }

    private static object Unwrap(T input) => input switch
    {
        IUnion { Value: { } value } => value,
        null or IUnion { Value: null } => throw new ArgumentException($"Expected an initialized {typeof(T)}."),
        _ => input,
    };
}

/// <summary>Reads the metadata the F# compiler puts on unions and records.</summary>
internal static class FSharpMetadata
{
    // F# emits these SourceConstructFlags in CompilationMappingAttribute metadata.
    internal const int KindMask = 31, SumType = 1, RecordType = 2, Field = 4, UnionCase = 8;
    private const string MappingAttribute = "Microsoft.FSharp.Core.CompilationMappingAttribute";

    internal static CustomAttributeData? Mapping(MemberInfo member, int kind) =>
        member.GetCustomAttributesData().FirstOrDefault(attribute => attribute.AttributeType.FullName == MappingAttribute &&
            attribute.ConstructorArguments.Count > 0 &&
            attribute.ConstructorArguments[0].Value is int flags && (flags & KindMask) == kind);

    internal static bool IsUnion(Type type) => Mapping(type, SumType) is not null;

    /// <summary>The payload type of a union case factory, such as <c>Step.NewConfirming(Confirming)</c>.</summary>
    internal static Type? CasePayload(MethodBase method) =>
        method is MethodInfo { IsStatic: true } factory && Mapping(factory, UnionCase) is not null &&
        factory.GetParameters() is [{ ParameterType: var payload }] ? payload : null;

    /// <summary>The payload types of every case of a union.</summary>
    // slopwatch-ignore: SW002 F# union case reflection requires preserved compiler metadata on the standard runtime.
    [UnconditionalSuppressMessage("Trimming", "IL2070", Justification = "The graph check runs only on the standard runtime.")]
    internal static Type[] CasePayloads(Type union) =>
        union.GetMethods(BindingFlags.Public | BindingFlags.Static)
            .Select(CasePayload).OfType<Type>().Distinct().ToArray();
}
