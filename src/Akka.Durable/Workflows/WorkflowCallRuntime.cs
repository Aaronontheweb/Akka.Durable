using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable;

internal static class WorkflowCallRuntime
{
    private static StoredArgument ToStoredArgument(CallArgument argument) => argument.Kind switch
    {
        CallArgumentKind.Value => new StoredArgument((int)StoredArgumentKind.Value, argument.Value),
        CallArgumentKind.Token => new StoredArgument((int)StoredArgumentKind.CancellationToken),
        CallArgumentKind.Delivery => new StoredArgument((int)StoredArgumentKind.Delivery),
        _ => throw new InvalidOperationException("Unknown service argument kind."),
    };

    public static object? Invoke(MethodInfo method, object? target, object?[] arguments)
    {
        try
        {
            return method.Invoke(target, arguments);
        }
        catch (TargetInvocationException error) when (error.InnerException is { } cause)
        {
            ExceptionDispatchInfo.Throw(cause);
            throw;
        }
    }

    internal static StoredCall DescribeCall(ServiceCall call, RetryPolicy policy, bool hasAnswer, string? description) =>
        new(Reference(call.ServiceType, call.Method, call.Operation, call.Method.IsDefined(typeof(DurableAttribute), inherit: false)), [.. call.Arguments.Select(ToStoredArgument)],
            new WorkflowCallOptions(policy, hasAnswer, description));

    internal static async Task<object?> Call(StoredCall call, MethodInfo method, Type serviceType,
        IServiceProvider services, WorkDelivery delivery, CancellationToken cancellationToken)
    {
        var service = services.GetRequiredService(serviceType);
        var arguments = call.Arguments.Select<StoredArgument, object?>(argument => argument.Kind switch
        {
            (int)StoredArgumentKind.Value => argument.Value,
            (int)StoredArgumentKind.CancellationToken => cancellationToken,
            (int)StoredArgumentKind.Delivery => delivery,
            _ => throw new InvalidOperationException($"Unknown argument kind {argument.Kind} in {call.Operation}."),
        }).ToArray();

        var task = (Task?)Invoke(method, service, arguments)
            ?? throw new InvalidOperationException($"Durable operation {call.Operation} returned a null task.");
        await task.ConfigureAwait(false);
        var answer = call.Options.HasAnswer ? TaskResult(method, task) : null;
        if (answer is System.Runtime.CompilerServices.IUnion { Value: null })
            throw new InvalidOperationException($"Durable operation {call.Operation} returned an uninitialized reply union.");
        return answer;
    }

    [DynamicDependency(DynamicallyAccessedMemberTypes.PublicProperties, typeof(Task<>))]
    // slopwatch-ignore: SW002 Result is explicitly rooted on the open generic Task type above.
    [UnconditionalSuppressMessage("Trimming", "IL2075",
        Justification = "DynamicDependency roots the public Result property on Task<TResult>.")]
    private static object? TaskResult(MethodInfo method, Task task) =>
        method.ReturnType.GetProperty("Result")!.GetValue(task);

    private static StoredMethod Reference(Type type, MethodInfo method, string name, bool pinned) =>
        new(name, pinned ? null : type.FullName, pinned ? null : type.Assembly.GetName().Name, Signature(method, pinned));

    internal static string Signature(MethodInfo method, bool pinned) =>
        $"{TypeName(method.ReturnType, pinned)}({string.Join(",", method.GetParameters().Select(parameter => TypeName(parameter.ParameterType, pinned)))})";

    private static string TypeName(Type type, bool pinned)
    {
        if (!pinned) return type.ToString();
        if (type.IsArray)
            return $"{TypeName(type.GetElementType()!, pinned)}[{(type.IsSZArray ? "" : type.GetArrayRank() == 1 ? "*" : new string(',', type.GetArrayRank() - 1))}]";
        var definition = type.IsGenericType ? type.GetGenericTypeDefinition() : type;
        var name = $"{definition.FullName}@{definition.Assembly.GetName().Name}";
        return type.IsConstructedGenericType
            ? $"{name}<{string.Join(",", type.GenericTypeArguments.Select(argument => TypeName(argument, pinned)))}>"
            : name;
    }

}
