using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable;

internal static class WorkflowMethodPins
{
    // slopwatch-ignore-start: SW002 The legacy workflow pin check inspects service contracts retained in these loaded assemblies.
    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Only IL builds enumerate loaded workflow assemblies.")]
    [UnconditionalSuppressMessage("Trimming", "IL2075", Justification = "The workflow pin check uses available method metadata.")]
    // slopwatch-ignore-end
    internal static void Validate(IEnumerable<Type> workflows, IEnumerable<Type> containers, IServiceProviderIsService? services)
    {
        var known = workflows.Concat(containers).ToArray();
        var types = known.AsEnumerable();
        if (RuntimeFeature.IsDynamicCodeSupported)
        {
            var assemblies = known.Select(type => type.Assembly).ToHashSet();
            var references = assemblies.SelectMany(assembly => assembly.GetReferencedAssemblies())
                .Select(reference => reference.Name).ToHashSet(StringComparer.Ordinal);
            var durable = typeof(WorkflowMethodPins).Assembly.GetName().Name;
            assemblies.UnionWith(AppDomain.CurrentDomain.GetAssemblies().Where(assembly =>
                references.Contains(assembly.GetName().Name) &&
                assembly.GetReferencedAssemblies().Any(reference => reference.Name == durable)));
            types = types.Concat(assemblies.SelectMany(assembly => assembly.GetTypes()));
        }

        var pins = new Dictionary<string, MethodInfo>(StringComparer.Ordinal);
        foreach (var service in types.Distinct().Where(type => !type.ContainsGenericParameters && services?.IsService(type) == true))
        foreach (var contract in service.IsInterface ? service.GetInterfaces().Prepend(service) : [service])
        foreach (var method in contract.GetMethods(BindingFlags.Public | BindingFlags.Instance))
        {
            if (method.GetCustomAttribute<DurableAttribute>() is not { } pin)
                continue;
            if (method.IsGenericMethod || method.GetParameters().Any(parameter => parameter.ParameterType.IsByRef))
                throw new InvalidOperationException($"Durable operation '{pin.Name}' must be a public non-generic service method with value parameters.");

            var name = WorkNames.Validate(pin.Name, method);
            if (!pins.TryAdd(name, method) && !pins[name].Equals(method))
                throw new InvalidOperationException($"Durable pin '{name}' is declared by both " +
                    $"{pins[name].DeclaringType}.{pins[name].Name} and {method.DeclaringType}.{method.Name}. " +
                    "Use a distinct [Durable] name for each workflow service method.");
        }
    }
}
