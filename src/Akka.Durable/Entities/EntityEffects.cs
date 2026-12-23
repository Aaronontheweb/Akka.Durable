using System.Collections.Immutable;
using System.Reflection;
using System.Runtime.CompilerServices;
using Akka.Serialization.V2;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable;

/// <summary>The reason, time and delivery when an effect ends without an answer.</summary>
public readonly record struct WorkGaveUp(WorkGiveUpReason Reason, DateTimeOffset UtcNow, WorkDelivery Delivery)
{
    /// <summary>The exception message when available, otherwise a description of the reason.</summary>
    public string Error
    {
        get => !string.IsNullOrEmpty(field) ? field : Reason switch
        {
            WorkGiveUpReason.GuardRejected => "The work guard rejected the attempt.",
            WorkGiveUpReason.DeadlineExpired => "The work deadline expired.",
            WorkGiveUpReason.RetriesExhausted => "The work retries were exhausted.",
            WorkGiveUpReason.OutcomeUnknown => "The work outcome is unknown.",
            _ => Reason.ToString(),
        };
        init;
    }
}

/// <summary>Registers acknowledgement-only effects for an entity.</summary>
public sealed class EffectBuilder<TState>
{
    private readonly EntityTypeName _entity;
    internal ImmutableDictionary<Type, EffectRegistration<TState>> Effects { get; }

    internal EffectBuilder(EntityTypeName entity) : this(entity, ImmutableDictionary<Type, EffectRegistration<TState>>.Empty) { }

    private EffectBuilder(EntityTypeName entity, ImmutableDictionary<Type, EffectRegistration<TState>> effects) =>
        (_entity, Effects) = (entity, effects);

    /// <summary>Registers work that acknowledges success when its handler completes.</summary>
    public EffectBuilder<TState> Effect<TService, TEffect>(
        Func<EffectContext, TService, TEffect, Task> handle, UnboundedRetry? retry = null)
        where TService : notnull where TEffect : notnull =>
        new(_entity, Effects.Add(_entity,
            EffectRegistration<TState>.Create(EffectHandlers.Box(handle), null, null, retry, null, null)));

    /// <summary>Registers work that needs no service and acknowledges success when its handler completes.</summary>
    public EffectBuilder<TState> Effect<TEffect>(
        Func<EffectContext, TEffect, Task> handle, UnboundedRetry? retry = null)
        where TEffect : notnull =>
        new(_entity, Effects.Add(_entity,
            EffectRegistration<TState>.Create(EffectHandlers.Box(handle), null, null, retry, null, null)));
}

/// <summary>Registers effects for an entity that can decide their outcomes.</summary>
public sealed class EffectBuilder<TState, TOutcome> where TOutcome : notnull
{
    private readonly EntityTypeName _entity;
    internal ImmutableDictionary<Type, EffectRegistration<TState>> Effects { get; }

    internal EffectBuilder(EntityTypeName entity) : this(entity, ImmutableDictionary<Type, EffectRegistration<TState>>.Empty) { }

    private EffectBuilder(EntityTypeName entity, ImmutableDictionary<Type, EffectRegistration<TState>> effects) =>
        (_entity, Effects) = (entity, effects);

    /// <summary>Registers a handler that returns a result and maps it to an outcome.</summary>
    public EffectBuilder<TState, TOutcome> Effect<TService, TEffect, TResult>(
        Func<EffectContext, TService, TEffect, Task<TResult>> handle, Func<TEffect, TResult, TOutcome> answer, UnboundedRetry? retry = null)
        where TService : notnull where TEffect : notnull =>
        Register(EffectHandlers.Box(handle), Bind(answer), null, retry, null, null, typeof(TResult), answer.Method);

    /// <summary>Registers a handler that needs no service, returns a result and maps it to an outcome.</summary>
    public EffectBuilder<TState, TOutcome> Effect<TEffect, TResult>(
        Func<EffectContext, TEffect, Task<TResult>> handle, Func<TEffect, TResult, TOutcome> answer, UnboundedRetry? retry = null)
        where TEffect : notnull =>
        Register(EffectHandlers.Box(handle), Bind(answer), null, retry, null, null, typeof(TResult), answer.Method);

    // One overload per handler shape for all stop conditions lets F# infer the give-up lambda's parameter types.
    /// <summary>Registers a result handler that can give up on retry exhaustion, guard rejection or expiry.</summary>
    public EffectBuilder<TState, TOutcome> Effect<TService, TEffect, TResult>(
        Func<EffectContext, TService, TEffect, Task<TResult>> handle, Func<TEffect, TResult, TOutcome> answer,
        Func<TEffect, WorkGaveUp, TOutcome> gaveUp, RetryPolicy? retry = null,
        Func<TState, TEffect, bool>? guard = null, Func<TEffect, DateTimeOffset?>? notAfter = null)
        where TService : notnull where TEffect : notnull
    {
        ArgumentNullException.ThrowIfNull(gaveUp);
        return Register(EffectHandlers.Box(handle), Bind(answer), gaveUp, retry, guard, notAfter, typeof(TResult), answer.Method);
    }

    /// <summary>Registers a result handler that needs no service and can give up on retry exhaustion, guard rejection or expiry.</summary>
    public EffectBuilder<TState, TOutcome> Effect<TEffect, TResult>(
        Func<EffectContext, TEffect, Task<TResult>> handle, Func<TEffect, TResult, TOutcome> answer,
        Func<TEffect, WorkGaveUp, TOutcome> gaveUp, RetryPolicy? retry = null,
        Func<TState, TEffect, bool>? guard = null, Func<TEffect, DateTimeOffset?>? notAfter = null)
        where TEffect : notnull
    {
        ArgumentNullException.ThrowIfNull(gaveUp);
        return Register(EffectHandlers.Box(handle), Bind(answer), gaveUp, retry, guard, notAfter, typeof(TResult), answer.Method);
    }

    /// <summary>Registers a handler that completes without a result. The optional answer maps the effect to an outcome.</summary>
    public EffectBuilder<TState, TOutcome> Effect<TService, TEffect>(
        Func<EffectContext, TService, TEffect, Task> handle, Func<TEffect, TOutcome>? answer = null,
        UnboundedRetry? retry = null)
        where TService : notnull where TEffect : notnull =>
        Register(EffectHandlers.Box(handle), BindCompletion(answer), null, retry, null, null, answerMethod: answer?.Method);

    /// <summary>Registers a handler that needs no service and completes without a result. The optional answer maps the effect to an outcome.</summary>
    public EffectBuilder<TState, TOutcome> Effect<TEffect>(
        Func<EffectContext, TEffect, Task> handle, Func<TEffect, TOutcome>? answer = null,
        UnboundedRetry? retry = null)
        where TEffect : notnull =>
        Register(EffectHandlers.Box(handle), BindCompletion(answer), null, retry, null, null, answerMethod: answer?.Method);

    /// <summary>Registers a handler without a result that can give up on retry exhaustion, guard rejection or expiry.</summary>
    public EffectBuilder<TState, TOutcome> Effect<TService, TEffect>(
        Func<EffectContext, TService, TEffect, Task> handle, Func<TEffect, WorkGaveUp, TOutcome> gaveUp,
        Func<TEffect, TOutcome>? answer = null, RetryPolicy? retry = null,
        Func<TState, TEffect, bool>? guard = null, Func<TEffect, DateTimeOffset?>? notAfter = null)
        where TService : notnull where TEffect : notnull
    {
        ArgumentNullException.ThrowIfNull(gaveUp);
        return Register(EffectHandlers.Box(handle), BindCompletion(answer), gaveUp, retry, guard, notAfter, answerMethod: answer?.Method);
    }

    /// <summary>Registers a handler that needs no service, has no result, and can give up on retry exhaustion, guard rejection or expiry.</summary>
    public EffectBuilder<TState, TOutcome> Effect<TEffect>(
        Func<EffectContext, TEffect, Task> handle, Func<TEffect, WorkGaveUp, TOutcome> gaveUp,
        Func<TEffect, TOutcome>? answer = null, RetryPolicy? retry = null,
        Func<TState, TEffect, bool>? guard = null, Func<TEffect, DateTimeOffset?>? notAfter = null)
        where TEffect : notnull
    {
        ArgumentNullException.ThrowIfNull(gaveUp);
        return Register(EffectHandlers.Box(handle), BindCompletion(answer), gaveUp, retry, guard, notAfter, answerMethod: answer?.Method);
    }

    /// <summary>Starts a workflow from an effect record and maps its eventual result to an outcome.</summary>
    public EffectBuilder<TState, TOutcome> WorkflowEffect<TEffect, TResult>(
        Func<TEffect, WorkflowEffectStart<TResult>> start, Func<TEffect, TResult, TOutcome> answer)
        where TEffect : notnull where TResult : notnull
    {
        ArgumentNullException.ThrowIfNull(start);
        ArgumentNullException.ThrowIfNull(answer);
        return Add(EffectRegistration<TState>.Create(
            EffectHandlers.Box((EffectContext context, TEffect effect) => context.Start(start(effect))),
            Bind(answer), null, null, null, null) with
        {
            Start = effect => start((TEffect)effect).Request,
            ResultType = typeof(TResult),
            OutcomeMappers = [answer.Method],
        });
    }

    /// <summary>Starts a workflow from an effect record. The workflow's outcome is the entity's outcome.</summary>
    public EffectBuilder<TState, TOutcome> WorkflowEffect<TEffect>(Func<TEffect, WorkflowEffectStart<TOutcome>> start)
        where TEffect : notnull =>
        WorkflowEffect(start, SameOutcome<TEffect>);

    private static TOutcome SameOutcome<TEffect>(TEffect effect, TOutcome outcome) => outcome;

    private static Func<object, object?, object> Bind<TEffect, TResult>(Func<TEffect, TResult, TOutcome> answer)
    {
        ArgumentNullException.ThrowIfNull(answer);
        return (effect, result) =>
        {
            if (result is not TResult && (result is not null || default(TResult) is not null))
                throw new ArgumentException($"Effect {typeof(TEffect).FullName} expects an answer of type {typeof(TResult)}. " +
                    $"Received {result?.GetType().ToString() ?? "null"}.", nameof(answer));
            return RequireOutcome(answer((TEffect)effect, (TResult)result!));
        };
    }

    private static Func<object, object?, object>? BindCompletion<TEffect>(Func<TEffect, TOutcome>? answer) =>
        answer is null ? null : (effect, result) =>
        {
            if (result is not null)
                throw new ArgumentException($"Effect {typeof(TEffect).FullName} has no answer value. " +
                    "Call WhenAnswered with just the work item.", nameof(answer));
            return RequireOutcome(answer((TEffect)effect));
        };

    private static object RequireOutcome(TOutcome outcome) =>
        outcome is null or IUnion { Value: null }
            ? throw new InvalidOperationException($"The effect mapping returned an uninitialized {typeof(TOutcome)}.")
            : outcome;

    private EffectBuilder<TState, TOutcome> Register<TEffect>(
        EffectHandler<TEffect> handle, Func<object, object?, object>? answer,
        Func<TEffect, WorkGaveUp, TOutcome>? gaveUp, RetryPolicy? retry,
        Func<TState, TEffect, bool>? guard, Func<TEffect, DateTimeOffset?>? notAfter, Type? resultType = null, MethodInfo? answerMethod = null)
        where TEffect : notnull =>
        Add(EffectRegistration<TState>.Create(handle, answer,
            gaveUp is null ? null : (effect, failure) => RequireOutcome(gaveUp((TEffect)effect, failure)),
            retry, guard, notAfter) with
        {
            ResultType = resultType,
            OutcomeMappers = [.. new[] { answerMethod, gaveUp?.Method }.OfType<MethodInfo>()],
        });

    private EffectBuilder<TState, TOutcome> Add(EffectRegistration<TState> registration) =>
        new(_entity, Effects.Add(_entity, registration));
}

/// <summary>A boxed handler: the service it needs (null for none), and how to run it.</summary>
internal sealed record EffectHandler<TEffect>(Type? ServiceType, Func<EffectContext, object?, TEffect, Task<object?>> Run)
    where TEffect : notnull;

internal static class EffectHandlers
{
    internal static EffectHandler<TEffect> Box<TService, TEffect>(Func<EffectContext, TService, TEffect, Task> handle)
        where TService : notnull where TEffect : notnull
    {
        ArgumentNullException.ThrowIfNull(handle);
        RejectContextAsService<TService, TEffect>();
        return new(typeof(TService), async (context, service, effect) =>
        {
            await handle(context, (TService)service!, effect).ConfigureAwait(false);
            return null;
        });
    }

    internal static EffectHandler<TEffect> Box<TService, TEffect, TResult>(Func<EffectContext, TService, TEffect, Task<TResult>> handle)
        where TService : notnull where TEffect : notnull
    {
        ArgumentNullException.ThrowIfNull(handle);
        RejectContextAsService<TService, TEffect>();
        return new(typeof(TService), async (context, service, effect) =>
            Checked<TEffect>(await handle(context, (TService)service!, effect).ConfigureAwait(false)));
    }

    internal static EffectHandler<TEffect> Box<TEffect>(Func<EffectContext, TEffect, Task> handle) where TEffect : notnull
    {
        ArgumentNullException.ThrowIfNull(handle);
        return new(null, async (context, _, effect) =>
        {
            await handle(context, effect).ConfigureAwait(false);
            return null;
        });
    }

    internal static EffectHandler<TEffect> Box<TEffect, TResult>(Func<EffectContext, TEffect, Task<TResult>> handle) where TEffect : notnull
    {
        ArgumentNullException.ThrowIfNull(handle);
        return new(null, async (context, _, effect) => Checked<TEffect>(await handle(context, effect).ConfigureAwait(false)));
    }

    // The context is always the first parameter. As the service it would be resolved from DI and fail at host start.
    private static void RejectContextAsService<TService, TEffect>()
    {
        if (typeof(TService) == typeof(EffectContext))
            throw new InvalidOperationException($"The handler of {typeof(TEffect).Name} takes EffectContext twice. " +
                $"Take it once, as the first parameter: (EffectContext context, {typeof(TEffect).Name} effect) => ...");
    }

    private static object? Checked<TEffect>(object? value) =>
        value is IUnion { Value: null }
            ? throw new InvalidOperationException($"Effect {typeof(TEffect).Name} returned an uninitialized reply union.")
            : value;

    internal static ImmutableDictionary<Type, EffectRegistration<TState>> Add<TState>(
        this ImmutableDictionary<Type, EffectRegistration<TState>> effects,
        EntityTypeName entity, EffectRegistration<TState> registration)
    {
        var type = registration.EffectType;
        if (type == typeof(object))
            throw new InvalidOperationException($"Entity [{entity.Value}] registers an effect handler for object. " +
                "Type the effect parameter in the handler lambda, for example (EffectContext context, YourService service, YourEffect effect) => ...");
        if (effects.ContainsKey(type))
            throw new InvalidOperationException($"Entity [{entity.Value}] registers Effect<{type.Name}> twice.");
        return effects.Add(type, registration);
    }
}

internal static class EffectNames
{
    internal static string? ExplicitManifest(Type effectType)
    {
        var manifest = effectType.GetCustomAttribute<AkkaSerializableAttribute>()?.Manifest;
        return string.IsNullOrWhiteSpace(manifest) ? null : manifest;
    }

    internal static string MissingManifest(Type effectType) =>
        $"Effect {effectType} needs an explicit manifest. Add [AkkaSerializable(Manifest = \"name\")] to the effect type.";
}

/// <summary>Read-only settings for a registered entity effect.</summary>
public sealed class RegisteredEffect
{
    private readonly Func<object, DateTimeOffset?>? _deadline;

    internal RegisteredEffect(Type effectType, RetryPolicy retry, bool hasGiveUp, bool hasGuard,
        Func<object, DateTimeOffset?>? deadline)
    {
        EffectType = effectType;
        var manifest = EffectNames.ExplicitManifest(effectType);
        Manifest = manifest ?? effectType.FullName!;
        HasExplicitManifest = manifest is not null;
        Retry = retry;
        HasGiveUp = hasGiveUp;
        HasGuard = hasGuard;
        _deadline = deadline;
    }

    public Type EffectType { get; }

    /// <summary>The explicit manifest or the CLR type name when none is declared.</summary>
    public string Manifest { get; }
    internal bool HasExplicitManifest { get; }

    public RetryPolicy Retry { get; }
    public bool HasGiveUp { get; }
    public bool HasGuard { get; }

    /// <summary>Returns the deadline for this effect value, or null when it has no deadline.</summary>
    public DateTimeOffset? DeadlineFor(object effect)
    {
        ArgumentNullException.ThrowIfNull(effect);
        if (!EffectType.IsInstanceOfType(effect))
            throw new ArgumentException($"Expected an effect of type {EffectType}. Received {effect.GetType()}.", nameof(effect));
        return _deadline?.Invoke(effect);
    }
}

internal sealed record EffectRegistration<TState>(
    Type EffectType, Type? ServiceType,
    Func<object, IServiceProvider, EffectContext, Task<object?>> Invoke,
    Func<object, object?, object>? Answer,
    Func<object, WorkGaveUp, object>? GaveUp,
    RetryPolicy Retry, Func<TState, object, bool>? Guard, Func<object, DateTimeOffset?>? Deadline)
{
    internal Func<object, StartRequest>? Start { get; init; }
    internal Type? ResultType { get; init; }
    internal ImmutableArray<MethodInfo> OutcomeMappers { get; init; } = [];

    internal RegisteredEffect Inspect() => new(EffectType, Retry, GaveUp is not null, Guard is not null, Deadline);

    internal static EffectRegistration<TState> Create<TEffect>(
        EffectHandler<TEffect> handle, Func<object, object?, object>? answer,
        Func<object, WorkGaveUp, object>? gaveUp, RetryPolicy? retry,
        Func<TState, TEffect, bool>? guard, Func<TEffect, DateTimeOffset?>? notAfter)
        where TEffect : notnull =>
        new(typeof(TEffect), handle.ServiceType,
            (effect, services, context) => handle.Run(context,
                handle.ServiceType is { } serviceType ? services.GetRequiredService(serviceType) : null,
                (TEffect)effect),
            answer, gaveUp, retry ?? Akka.Durable.Retry.Default,
            guard is null ? null : (state, effect) => guard(state, (TEffect)effect),
            notAfter is null ? null : effect => notAfter((TEffect)effect));

    public void Validate(EntityTypeName entity)
    {
        if (GaveUp is not null) return;
        var reason = Retry.Attempts is not null ? "a bounded policy" : Guard is not null ? "a guard" : Deadline is not null ? "a deadline" : null;
        if (reason is not null)
            throw new InvalidOperationException($"Entity [{entity.Value}] Effect<{EffectType.Name}> has {reason}. " +
                "Add gaveUp: to the Effect registration.");
    }

    internal void ValidateService(IServiceProvider services)
    {
        if (MissingService(services) is { } problem)
            throw new InvalidOperationException(problem);
    }

    internal string? MissingService(IServiceProvider services)
    {
        if (ServiceType is not { } serviceType) return null;

        var registered = services.GetService<IServiceProviderIsService>()?.IsService(serviceType)
            ?? IsServiceInScope(services, serviceType);
        return registered ? null : $"Work '{EffectType.Name}' requires service {serviceType.FullName}. " +
            $"Register it in the host, for example with services.AddScoped<{serviceType.Name}, YourImplementation>().";
    }

    private static bool IsServiceInScope(IServiceProvider services, Type serviceType)
    {
        using var scope = services.CreateScope();
        return scope.ServiceProvider.GetService(serviceType) is not null;
    }
}
