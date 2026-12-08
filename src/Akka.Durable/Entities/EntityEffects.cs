using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable;

/// <summary>The time and delivery of a successful effect attempt.</summary>
public readonly record struct WorkAnswer(DateTimeOffset UtcNow, WorkDelivery Delivery);

/// <summary>The reason, time and delivery when an effect ends without an answer.</summary>
public readonly record struct WorkGaveUp(WorkGiveUpReason Reason, DateTimeOffset UtcNow, WorkDelivery Delivery);

/// <summary>Registers an effect handler and maps its result to commands of the entity.</summary>
public static class EntityEffects
{
    public static EntityDefinition<TState, TCommand, TEvent> Effect<
        TState, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TCommand, TEvent,
        TService, TEffect, TResult, TAnswer>(
        this EntityDefinition<TState, TCommand, TEvent> definition,
        Func<TService, TEffect, Task<TResult>> handle, Func<TEffect, TResult, WorkAnswer, TAnswer> answer,
        RetryPolicy? retry = null, Func<TState, TEffect, bool>? @while = null, Func<TEffect, DateTimeOffset?>? notAfter = null)
        where TService : notnull where TEffect : notnull where TAnswer : notnull =>
        Add<TState, TCommand, TEvent, TService, TEffect>(definition, Box(handle), Bind<TCommand, TEffect, TResult, TAnswer>(answer),
            null, retry, @while, notAfter);

    public static EntityDefinition<TState, TCommand, TEvent> Effect<
        TState, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TCommand, TEvent,
        TService, TEffect, TResult, TAnswer, TFailure>(
        this EntityDefinition<TState, TCommand, TEvent> definition,
        Func<TService, TEffect, Task<TResult>> handle, Func<TEffect, TResult, WorkAnswer, TAnswer> answer,
        Func<TEffect, WorkGaveUp, TFailure> gaveUp, RetryPolicy? retry = null,
        Func<TState, TEffect, bool>? @while = null, Func<TEffect, DateTimeOffset?>? notAfter = null)
        where TService : notnull where TEffect : notnull where TAnswer : notnull where TFailure : notnull =>
        Add<TState, TCommand, TEvent, TService, TEffect>(definition, Box(handle), Bind<TCommand, TEffect, TResult, TAnswer>(answer),
            BindFailure<TCommand, TEffect, TFailure>(gaveUp), retry, @while, notAfter);

    public static EntityDefinition<TState, TCommand, TEvent> Effect<TState, TCommand, TEvent, TService, TEffect>(
        this EntityDefinition<TState, TCommand, TEvent> definition,
        Func<TService, TEffect, Task> handle, RetryPolicy? retry = null,
        Func<TState, TEffect, bool>? @while = null, Func<TEffect, DateTimeOffset?>? notAfter = null)
        where TService : notnull where TEffect : notnull =>
        Add<TState, TCommand, TEvent, TService, TEffect>(definition, Box(handle), null, null, retry, @while, notAfter);

    public static EntityDefinition<TState, TCommand, TEvent> Effect<
        TState, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TCommand, TEvent,
        TService, TEffect, TAnswer>(
        this EntityDefinition<TState, TCommand, TEvent> definition,
        Func<TService, TEffect, Task> handle, Func<TEffect, WorkAnswer, TAnswer> answer,
        RetryPolicy? retry = null, Func<TState, TEffect, bool>? @while = null, Func<TEffect, DateTimeOffset?>? notAfter = null)
        where TService : notnull where TEffect : notnull where TAnswer : notnull =>
        Add<TState, TCommand, TEvent, TService, TEffect>(definition, Box(handle), BindAnswer<TCommand, TEffect, TAnswer>(answer),
            null, retry, @while, notAfter);

    public static EntityDefinition<TState, TCommand, TEvent> Effect<
        TState, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TCommand, TEvent,
        TService, TEffect, TFailure>(
        this EntityDefinition<TState, TCommand, TEvent> definition,
        Func<TService, TEffect, Task> handle, Func<TEffect, WorkGaveUp, TFailure> gaveUp,
        RetryPolicy? retry = null, Func<TState, TEffect, bool>? @while = null, Func<TEffect, DateTimeOffset?>? notAfter = null)
        where TService : notnull where TEffect : notnull where TFailure : notnull =>
        Add<TState, TCommand, TEvent, TService, TEffect>(definition, Box(handle), null,
            BindFailure<TCommand, TEffect, TFailure>(gaveUp), retry, @while, notAfter);

    public static EntityDefinition<TState, TCommand, TEvent> Effect<
        TState, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TCommand, TEvent,
        TService, TEffect, TAnswer, TFailure>(
        this EntityDefinition<TState, TCommand, TEvent> definition,
        Func<TService, TEffect, Task> handle, Func<TEffect, WorkAnswer, TAnswer> answer,
        Func<TEffect, WorkGaveUp, TFailure> gaveUp, RetryPolicy? retry = null,
        Func<TState, TEffect, bool>? @while = null, Func<TEffect, DateTimeOffset?>? notAfter = null)
        where TService : notnull where TEffect : notnull where TAnswer : notnull where TFailure : notnull =>
        Add<TState, TCommand, TEvent, TService, TEffect>(definition, Box(handle), BindAnswer<TCommand, TEffect, TAnswer>(answer),
            BindFailure<TCommand, TEffect, TFailure>(gaveUp), retry, @while, notAfter);

    /// <summary>Starts a workflow from an effect record and maps its eventual outcome to a command.</summary>
    public static EntityDefinition<TState, TCommand, TEvent> Effect<
        TState, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TCommand, TEvent,
        TEffect, TResult, TAnswer>(
        this EntityDefinition<TState, TCommand, TEvent> definition,
        Func<TEffect, WorkflowEffectStart<TResult>> start, Func<TEffect, TResult, WorkAnswer, TAnswer> answer)
        where TEffect : notnull where TResult : notnull where TAnswer : notnull
    {
        ArgumentNullException.ThrowIfNull(start);
        var handler = Add<TState, TCommand, TEvent, EffectContext, TEffect>(definition,
            async (context, effect) => await context.Start(start(effect)).ConfigureAwait(false),
            Bind<TCommand, TEffect, TResult, TAnswer>(answer), null, null, null, null);
        var effectType = typeof(TEffect);
        return handler with
        {
            Effects = handler.Effects.SetItem(effectType,
                handler.Effects[effectType] with { Start = effect => start((TEffect)effect).Request }),
        };
    }

    private static Func<TService, TEffect, Task<object?>> Box<TService, TEffect>(Func<TService, TEffect, Task> handle)
    {
        ArgumentNullException.ThrowIfNull(handle);
        return async (service, effect) =>
        {
            await handle(service, effect).ConfigureAwait(false);
            return null;
        };
    }

    private static Func<TService, TEffect, Task<object?>> Box<TService, TEffect, TResult>(Func<TService, TEffect, Task<TResult>> handle)
    {
        ArgumentNullException.ThrowIfNull(handle);
        return async (service, effect) =>
        {
            var value = await handle(service, effect).ConfigureAwait(false);
            if (value is IUnion { Value: null })
                throw new InvalidOperationException($"Effect {typeof(TEffect).Name} returned an uninitialized reply union.");
            return value;
        };
    }

    private static EffectMapping<TCommand, (object? Value, WorkAnswer At)> Bind<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TCommand, TEffect, TResult, TAnswer>(
        Func<TEffect, TResult, WorkAnswer, TAnswer> map)
    {
        ArgumentNullException.ThrowIfNull(map);
        return Mapping<TCommand, TAnswer, (object? Value, WorkAnswer At)>((effect, reply) =>
        {
            if (reply.Value is not TResult && (reply.Value is not null || default(TResult) is not null))
                throw new ArgumentException($"The answer must be a {typeof(TResult)}.", "answer");
            return map((TEffect)effect, (TResult)reply.Value!, reply.At);
        });
    }

    private static EffectMapping<TCommand, (object? Value, WorkAnswer At)> BindAnswer<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TCommand, TEffect, TAnswer>(
        Func<TEffect, WorkAnswer, TAnswer> map)
    {
        ArgumentNullException.ThrowIfNull(map);
        return Mapping<TCommand, TAnswer, (object? Value, WorkAnswer At)>((effect, reply) =>
        {
            if (reply.Value is not null)
                throw new ArgumentException("This effect has no result value.", "answer");
            return map((TEffect)effect, reply.At);
        });
    }

    private static EffectMapping<TCommand, WorkGaveUp> BindFailure<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TCommand, TEffect, TFailure>(
        Func<TEffect, WorkGaveUp, TFailure> map)
    {
        ArgumentNullException.ThrowIfNull(map);
        return Mapping<TCommand, TFailure, WorkGaveUp>((effect, failure) => map((TEffect)effect, failure));
    }

    private static EffectMapping<TCommand, TArrival> Mapping<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TCommand, TOutcome, TArrival>(
        Func<object, TArrival, TOutcome> map)
    {
        var outcome = typeof(TOutcome);
        var command = typeof(TCommand);
        var union = typeof(IUnion).IsAssignableFrom(command);
        var constructor = union && outcome != command ? command.GetConstructor([outcome]) : null;
        var canMap = union ? constructor is not null : command.IsAssignableFrom(outcome);
        return new(outcome, canMap, (effect, arrival) =>
        {
            var value = map(effect, arrival);
            if (value is null)
                throw new InvalidOperationException($"The effect mapping returned a null {outcome.Name}.");
            return constructor is null ? (TCommand)(object)value : (TCommand)constructor.Invoke([value]);
        });
    }

    private static EntityDefinition<TState, TCommand, TEvent> Add<TState, TCommand, TEvent, TService, TEffect>(
        EntityDefinition<TState, TCommand, TEvent> definition, Func<TService, TEffect, Task<object?>> handle,
        EffectMapping<TCommand, (object? Value, WorkAnswer At)>? answer, EffectMapping<TCommand, WorkGaveUp>? gaveUp,
        RetryPolicy? retry, Func<TState, TEffect, bool>? guard, Func<TEffect, DateTimeOffset?>? notAfter)
        where TService : notnull where TEffect : notnull
    {
        var type = typeof(TEffect);
        if (definition.Effects.ContainsKey(type))
            throw new InvalidOperationException($"Entity [{definition.TypeName.Value}] registers Effect<{type.Name}> twice.");

        var registration = new EffectRegistration<TState, TCommand>(
            type, typeof(TService) == typeof(EffectContext) ? null : typeof(TService),
            (effect, services, context) => handle(
                typeof(TService) == typeof(EffectContext) ? (TService)(object)context : services.GetRequiredService<TService>(), (TEffect)effect),
            answer, gaveUp, retry ?? Retry.Default,
            guard is null ? null : (state, effect) => guard(state, (TEffect)effect),
            notAfter is null ? null : effect => notAfter((TEffect)effect));
        return definition with { Effects = definition.Effects.Add(type, registration) };
    }
}

internal sealed record EffectMapping<TCommand, TArrival>(
    Type CommandType, bool IsCommand, Func<object, TArrival, TCommand> Map);

internal sealed record EffectRegistration<TState, TCommand>(
    Type EffectType, Type? ServiceType,
    Func<object, IServiceProvider, EffectContext, Task<object?>> Invoke,
    EffectMapping<TCommand, (object? Value, WorkAnswer At)>? Answer,
    EffectMapping<TCommand, WorkGaveUp>? GaveUp,
    RetryPolicy Retry, Func<TState, object, bool>? Guard, Func<object, DateTimeOffset?>? Deadline)
{
    internal Func<object, StartRequest>? Start { get; init; }

    public void Validate(EntityTypeName entity, Type command)
    {
        if (Retry.Attempts is not null && GaveUp is null)
            throw new InvalidOperationException($"Entity [{entity.Value}] Effect<{EffectType.Name}> has a bounded policy. " +
                "Add gaveUp: to the Effect registration.");

        ValidateMapping(Answer?.CommandType, Answer?.IsCommand, "answer");
        ValidateMapping(GaveUp?.CommandType, GaveUp?.IsCommand, "gaveUp");

        void ValidateMapping(Type? type, bool? valid, string parameter)
        {
            if (valid is false)
                throw new InvalidOperationException($"Entity [{entity.Value}] Effect<{EffectType.Name}> maps {parameter}: to {type}. " +
                    $"Return a concrete command of {command} and handle it in Decide.");
        }
    }
}
