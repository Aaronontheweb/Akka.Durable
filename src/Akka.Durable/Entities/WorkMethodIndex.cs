using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.CompilerServices;
using Akka.Actor;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable;

/// <summary>The pinned methods available to one actor system, including during cold recovery.</summary>
internal sealed class WorkMethodIndex
{
    private const BindingFlags DeclaredMethods = BindingFlags.Public | BindingFlags.NonPublic |
        BindingFlags.Static | BindingFlags.Instance | BindingFlags.DeclaredOnly;
    private static readonly ConditionalWeakTable<ActorSystem, WorkMethodIndex> Indexes = new();
    private static readonly WorkMethodIndex Empty = new();
    private readonly Dictionary<string, Entry> _pins = new(StringComparer.Ordinal);

    public static WorkMethodIndex For(ActorSystem system) => Indexes.TryGetValue(system, out var index) ? index : Empty;

    public static void Register(ActorSystem system, WorkMethodIndex index) => Indexes.Add(system, index);

    // slopwatch-ignore-start: SW002 Startup discovers retained methods in the host's known assemblies. Explicit method containers root otherwise unreferenced pins under trimming.
    [UnconditionalSuppressMessage("Trimming", "IL2026",
        Justification = "Discovery uses retained types. WithDurableMethodContainer roots otherwise unreferenced pins.")]
    [UnconditionalSuppressMessage("Trimming", "IL2075",
        Justification = "Discovery uses retained methods. WithDurableMethodContainer roots otherwise unreferenced pins.")]
    // slopwatch-ignore-end
    public static WorkMethodIndex Build(IEnumerable<Type> entityTypes, IEnumerable<Type> containers,
        WorkServiceTypes? services, IServiceProviderIsService? registered = null)
    {
        var contracts = services?.Contracts ?? [];
        var known = entityTypes.Concat(containers).Concat(contracts).Concat(services?.Implementations ?? []).ToArray();
        var durableAssembly = typeof(WorkMethodIndex).Assembly;
        var durableName = durableAssembly.GetName().Name;
        var applicationAssemblies = known.Select(type => type.Assembly).Distinct().ToHashSet();
        if (RuntimeFeature.IsDynamicCodeSupported && services is null)
        {
            var references = applicationAssemblies.SelectMany(assembly => assembly.GetReferencedAssemblies())
                .Select(reference => reference.Name).ToHashSet(StringComparer.Ordinal);
            applicationAssemblies.UnionWith(AppDomain.CurrentDomain.GetAssemblies()
                .Where(assembly => references.Contains(assembly.GetName().Name)));
        }
        // Native AOT does not expose assembly references. Use the known types and explicitly
        // rooted containers there. On the JIT, discover adjacent continuation containers too.
        var types = (RuntimeFeature.IsDynamicCodeSupported
                ? known.Concat(applicationAssemblies.Where(assembly => assembly == durableAssembly ||
                    assembly.GetReferencedAssemblies().Any(reference => reference.Name == durableName))
                    .SelectMany(assembly => assembly.GetTypes()))
                : known)
            .Distinct().Where(type => !type.ContainsGenericParameters);

        var index = new WorkMethodIndex();
        foreach (var type in types)
        foreach (var method in type.GetMethods(DeclaredMethods))
        {
            if (!method.IsStatic || Steps.StepSurface.IsStepMethod(method) || method.GetCustomAttribute<DurableAttribute>() is not { } pin)
                continue;
            if (method.IsGenericMethod || method.GetParameters().Any(p => p.ParameterType.IsByRef))
                throw new InvalidOperationException($"Durable continuation '{pin.Name}' must be a named static non-generic method with value parameters.");
            index.Add(pin.Name, new Entry(method, Service: null));
        }

        // Workflow-only hosts need no entity registrations. Check their known service contracts
        // against DI without activating any service.
        var serviceTypes = services is null && registered is not null
            ? types.Where(registered.IsService)
            : contracts;
        foreach (var service in serviceTypes.Where(type => !type.ContainsGenericParameters))
        foreach (var contract in service.IsInterface ? service.GetInterfaces().Prepend(service) : [service])
        foreach (var method in contract.GetMethods(BindingFlags.Public | BindingFlags.Instance))
        {
            if (method.GetCustomAttribute<DurableAttribute>() is not { } pin)
                continue;
            if (method.IsGenericMethod || method.GetParameters().Any(p => p.ParameterType.IsByRef))
                throw new InvalidOperationException($"Durable operation '{pin.Name}' must be a public non-generic service method with value parameters.");
            index.Add(pin.Name, new Entry(method, service));
        }

        return index;
    }

    public void Verify(StoredMethod reference, MethodInfo method, Type? service)
    {
        if (!reference.IsPinned) return;
        var entry = Resolve(reference, operation: service is not null);
        if (!entry.Method.Equals(method) || entry.Service != service)
            throw new InvalidOperationException($"Durable pin '{reference.Name}' is registered for {Describe(entry)}, " +
                $"but this work uses {method.DeclaringType}.{method.Name}. Use distinct pins and register the method's container or service.");
    }

    public Entry Resolve(StoredMethod reference, bool operation)
    {
        if (!_pins.TryGetValue(reference.Name, out var entry) || (entry.Service is not null) != operation)
            throw new InvalidOperationException($"Stored durable pin '{reference.Name}' is missing. Restore its method, " +
                "register its service or add WithDurableMethodContainer for its declaring type, or update the stored work with an IReadEventAdapter.");
        if (entry.Signature != reference.Signature)
            throw new InvalidOperationException($"Stored durable pin '{reference.Name}' has an incompatible signature. " +
                $"Stored: {reference.Signature}. Current: {entry.Signature}. " +
                "Restore the signature or update the stored work with an IReadEventAdapter.");
        return entry;
    }

    public sealed record Entry(MethodInfo Method, Type? Service)
    {
        public string Signature { get; } = WorkRuntime.Signature(Method, pinned: true);
    }

    private void Add(string name, Entry entry)
    {
        WorkNames.Validate(name, entry.Method);
        if (_pins.TryAdd(name, entry))
            return;
        var existing = _pins[name];
        if (existing == entry)
            return;
        throw new InvalidOperationException($"Durable pin '{name}' is declared by both {Describe(existing)} and {Describe(entry)}. " +
            "Use a distinct [Durable] name for each method.");
    }

    private static string Describe(Entry entry) =>
        $"{entry.Method.DeclaringType}.{entry.Method.Name} {entry.Signature}" + (entry.Service is { } service ? $" (service {service})" : "");
}

internal sealed class WorkServiceTypes(IServiceCollection services)
{
    public Type[] Contracts { get; } = [.. services.Where(descriptor => !descriptor.IsKeyedService)
        .Select(descriptor => descriptor.ServiceType).Distinct()];

    public Type[] Implementations { get; } = [.. services.Where(descriptor => !descriptor.IsKeyedService)
        .Select(descriptor => descriptor.ImplementationType ?? descriptor.ImplementationInstance?.GetType())
        .OfType<Type>().Distinct()];
}
