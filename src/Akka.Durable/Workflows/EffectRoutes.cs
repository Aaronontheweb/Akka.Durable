using System.Collections.Immutable;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Akka.Durable;

internal sealed record EffectRoute(Type EffectType, Type OutcomeType, Type HandlerType, RetryPolicy? Policy)
{
    public string Registration => $"AddWorkflowEffectHandler<{EffectType.Name}, {OutcomeType.Name}, {HandlerType.Name}>()";
}

internal sealed class EffectRoutes
{
    private readonly ImmutableDictionary<Type, EffectRoute> _byType;

    public EffectRoutes(IEnumerable<EffectRoute> routes)
    {
        var byType = ImmutableDictionary.CreateBuilder<Type, EffectRoute>();
        foreach (var route in routes)
        {
            if (byType.TryGetValue(route.EffectType, out var first))
                throw DuplicateRoute(first, route);
            byType.Add(route.EffectType, route);
        }
        _byType = byType.ToImmutable();
    }

    public bool TryGet(Type effectType, out EffectRoute route) => _byType.TryGetValue(effectType, out route!);

    public static InvalidOperationException DuplicateRoute(EffectRoute first, EffectRoute second) => new(
        $"Two workflow effect handlers are registered for the effect {first.EffectType.Name}: {first.Registration} and " +
        $"{second.Registration}. Remove one of the registrations.");
}

/// <summary>Registers handlers for the workflow engine.</summary>
public static partial class DurableWorkflowHostingExtensions
{
    /// <summary>
    /// Registers <typeparamref name="THandler"/> as the handler of the effect <typeparamref name="TEffect"/>, with an
    /// answer of the workflow's fact type <typeparamref name="TOutcome"/>.
    /// </summary>
    /// <remarks>
    /// <para>The handler is scoped: each attempt gets a fresh DI scope. The registration also records where the effect
    /// type is handled, so an effect recovered after a restart finds its handler.</para>
    /// <para>One handler for each effect type. A second registration for the same effect type throws.</para>
    /// <para>Without <paramref name="retry"/>, an effect is attempted once. With it, the library runs the handler again
    /// after a failure, a time-out or a crash, until one attempt is acknowledged or the policy runs out. Giving a
    /// policy says the handler is safe to repeat. See <see cref="Retry"/>.</para>
    /// </remarks>
    /// <param name="services">The service collection.</param>
    /// <param name="retry">The retry policy. Null: one attempt.</param>
    /// <exception cref="InvalidOperationException">A handler is already registered for <typeparamref name="TEffect"/>.</exception>
    public static IServiceCollection AddWorkflowEffectHandler<TEffect, TOutcome,
        [System.Diagnostics.CodeAnalysis.DynamicallyAccessedMembers(
            System.Diagnostics.CodeAnalysis.DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
        this IServiceCollection services, RetryPolicy? retry = null)
        where TEffect : notnull
        where THandler : class, IEffectHandler<TEffect, TOutcome>
    {
        AddRoute(services, new EffectRoute(typeof(TEffect), typeof(TOutcome), typeof(THandler), retry));
        services.AddScoped<IEffectHandler<TEffect, TOutcome>, THandler>();
        return services;
    }

    private static void AddRoute(IServiceCollection services, EffectRoute route)
    {
        ArgumentNullException.ThrowIfNull(services);
        foreach (var registered in services)
            if (registered.ServiceType == typeof(EffectRoute)
                && registered.ImplementationInstance is EffectRoute existing
                && existing.EffectType == route.EffectType)
                throw EffectRoutes.DuplicateRoute(existing, route);

        services.AddSingleton(route);
        AddEffectRoutes(services);
    }

    private static void AddEffectRoutes(IServiceCollection services) =>
        services.TryAddSingleton(provider => new EffectRoutes(provider.GetServices<EffectRoute>()));
}
