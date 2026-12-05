using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;

namespace Akka.Durable;

/// <summary>Pins the name used to identify a service operation in stored work.</summary>
[AttributeUsage(AttributeTargets.Method, Inherited = false)]
public sealed class DurableOperationAttribute(string name) : Attribute
{
    public string Name { get; } = name;
}

/// <summary>Pins the name used to identify a static continuation in stored work.</summary>
[AttributeUsage(AttributeTargets.Method, Inherited = false)]
public sealed class DurableContinuationAttribute(string name) : Attribute
{
    public string Name { get; } = name;
}

/// <summary>Identifies one delivery of recorded work.</summary>
public readonly record struct WorkDelivery(string Id, int Attempt);

/// <summary>Placeholders that can be passed as arguments in a durable service call.</summary>
public static class Durable
{
    public static CancellationToken Token =>
        throw new InvalidOperationException("Use Durable.Token as a direct argument to the service call.");

    public static WorkDelivery Delivery =>
        throw new InvalidOperationException("Use Durable.Delivery as a direct argument to the service call.");
}

internal enum CallArgumentKind
{
    Value,
    Token,
    Delivery,
}

internal sealed record CallArgument(CallArgumentKind Kind, object? Value = null);

internal sealed class ServiceCall(
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] Type serviceType,
    MethodInfo method,
    string operation,
    ImmutableArray<CallArgument> arguments)
{
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)]
    public Type ServiceType { get; } = serviceType;

    public MethodInfo Method { get; } = method;
    public string Operation { get; } = operation;
    public ImmutableArray<CallArgument> Arguments { get; } = arguments;

    public static ServiceCall Capture(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] Type service,
        LambdaExpression expression)
    {
        ArgumentNullException.ThrowIfNull(expression);
        Expression body = expression.Body;
        if (body is UnaryExpression { NodeType: ExpressionType.Convert } conversion)
            body = conversion.Operand;
        if (body is not MethodCallExpression call || call.Object != expression.Parameters[0] ||
            !call.Method.IsPublic || call.Method.IsGenericMethod || call.Method.GetParameters().Any(p => p.ParameterType.IsByRef))
            throw new ArgumentException("Use a direct call to a public, non-generic service method in Work.Call.", nameof(expression));

        var arguments = call.Arguments.Select(CaptureArgument).ToImmutableArray();
        return new ServiceCall(service, call.Method, WorkNames.Operation(service, call.Method), arguments);
    }

    private static CallArgument CaptureArgument(Expression expression)
    {
        if (expression is MemberExpression { Expression: null } member && member.Member.DeclaringType == typeof(Durable))
        {
            if (member.Member.Name == nameof(Durable.Token))
                return new CallArgument(CallArgumentKind.Token);
            if (member.Member.Name == nameof(Durable.Delivery))
                return new CallArgument(CallArgumentKind.Delivery);
        }

        if (TryRead(expression, out var value))
            return new CallArgument(CallArgumentKind.Value, value);

        try
        {
            var read = Expression.Lambda<Func<object?>>(Expression.Convert(expression, typeof(object)));
            return new CallArgument(CallArgumentKind.Value, read.Compile(preferInterpretation: true)());
        }
        catch (InvalidOperationException error)
        {
            throw new ArgumentException(
                "Evaluate service arguments in the decision, or pass Durable.Token or Durable.Delivery as a direct argument.",
                nameof(expression), error);
        }
    }

    private static bool TryRead(Expression expression, out object? value)
    {
        if (expression is ConstantExpression constant)
        {
            value = constant.Value;
            return true;
        }
        if (expression is MemberExpression { Expression: { } parent } member && TryRead(parent, out var owner))
        {
            if (member.Member is FieldInfo field)
            {
                value = field.GetValue(owner);
                return true;
            }
            if (member.Member is PropertyInfo property && property.GetMethod is { } getter)
            {
                value = WorkRuntime.Invoke(getter, owner, []);
                return true;
            }
        }

        value = null;
        return false;
    }
}

internal static class WorkNames
{
    public static string Operation(Type service, MethodInfo method) =>
        Validate(method.GetCustomAttribute<DurableOperationAttribute>()?.Name
            ?? $"{service.FullName}.{method.Name}", method);

    public static string Continuation(MethodInfo method) =>
        Validate(method.GetCustomAttribute<DurableContinuationAttribute>()?.Name
            ?? $"{method.DeclaringType?.FullName}.{method.Name}", method);

    public static string Validate(string name, MethodInfo method)
    {
        if (string.IsNullOrWhiteSpace(name))
            throw new ArgumentException($"Supply a non-empty durable name for {method.DeclaringType?.FullName}.{method.Name}.");
        return name;
    }

    public static void RequireNamedStatic(Delegate? continuation, string parameter)
    {
        if (continuation is null)
            return;
        var method = continuation.Method;
        if (!method.IsStatic || method.IsGenericMethod || method.Name.Contains('<') || method.DeclaringType is null ||
            continuation.GetInvocationList().Length != 1)
            throw new ArgumentException($"Use a named static method for {parameter}: {method.Name} cannot be stored.", parameter);
    }
}
