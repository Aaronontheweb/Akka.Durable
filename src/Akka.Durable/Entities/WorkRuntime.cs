using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using Akka.Actor;
using Akka.Cluster.Sharding;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable;

internal static class WorkRuntime
{
    private static readonly ConcurrentDictionary<StoredMethod, MethodInfo> Operations = new();
    private static readonly ConcurrentDictionary<StoredMethod, MethodInfo> Continuations = new();

    internal static IStoredWork Store(WorkItem item, DateTimeOffset now, ImmutableDictionary<string, string>? headers,
        WorkMethodIndex? index = null, bool remember = true)
    {
        var continuation = item.Continuations;
        var options = new StoredWorkOptions(now, item.Policy.First, item.Policy.Max, item.Policy.Attempts ?? 0,
            continuation.Context, RememberContinuation(continuation.Then, index, remember),
            RememberContinuation(continuation.GaveUp, index, remember), RememberContinuation(continuation.Guard, index, remember),
            continuation.NotAfter, item.Description, headers, continuation.HasAnswer, continuation.GiveUpHasReason);

        return item.Request switch
        {
            CallRequest request => new StoredCall(RememberOperation(request.Call, index, remember),
                [.. request.Call.Arguments.Select(ToStoredArgument)], options),
            AskRequest request => new StoredAsk(request.Type.Value, request.Id.Value, request.Command,
                request.ReplyType.ToString(), options),
            SignalRequest request => new StoredSignal(request.Type.Value, request.Id.Value, request.Signal, options, request.WhenNotStarted),
            StartRequest request => new StoredStart(request.Type.Value, request.Id.Value, request.Input, options),
            _ => throw new InvalidOperationException("Unknown durable work request."),
        };
    }

    private static StoredArgument ToStoredArgument(CallArgument argument) => argument.Kind switch
    {
        CallArgumentKind.Value => new StoredArgument((int)StoredArgumentKind.Value, argument.Value),
        CallArgumentKind.Token => new StoredArgument((int)StoredArgumentKind.CancellationToken),
        CallArgumentKind.Delivery => new StoredArgument((int)StoredArgumentKind.Delivery),
        _ => throw new InvalidOperationException("Unknown service argument kind."),
    };

    private static StoredMethod RememberOperation(ServiceCall call, WorkMethodIndex? index, bool remember)
    {
        var pinned = call.Method.IsDefined(typeof(DurableOperationAttribute), inherit: false);
        var reference = Reference(call.ServiceType, call.Method, call.Operation, pinned);
        if (pinned)
            index?.Verify(reference, call.Method, call.ServiceType);
        else if (remember)
            Remember(Operations, reference, call.Method);
        return reference;
    }

    private static StoredMethod? RememberContinuation(MethodInfo? method, WorkMethodIndex? index, bool remember)
    {
        if (method is null)
            return null;
        var pinned = method.IsDefined(typeof(DurableContinuationAttribute), inherit: false);
        var reference = Reference(method.DeclaringType!, method, WorkNames.Continuation(method), pinned);
        if (pinned)
            index?.Verify(reference, method, service: null);
        else if (remember)
            Remember(Continuations, reference, method);
        return reference;
    }

    public static (MethodInfo Method, Type Service) Operation(StoredMethod reference, WorkMethodIndex index)
    {
        if (reference.IsPinned)
        {
            var entry = index.Resolve(reference, operation: true);
            return (entry.Method, entry.Service!);
        }
        return (Operations.GetOrAdd(reference, r => Find(r, operation: true)), ResolveType(reference));
    }

    public static MethodInfo? Continuation(StoredMethod? reference, WorkMethodIndex index) =>
        reference is null ? null : reference.IsPinned
            ? index.Resolve(reference, operation: false).Method
            : Continuations.GetOrAdd(reference, r => Find(r, operation: false));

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

    public static Decision<TCommand, TEvent> Continue<TState, TCommand, TEvent>(MethodInfo method, TState state,
        object? context, DecisionContext<TState, TCommand, TEvent> decisionContext, bool hasAnswer, object? answer)
    {
        var parameterCount = method.GetParameters().Length;
        object?[] arguments = hasAnswer
            ? parameterCount == 4 ? [state, answer, context, decisionContext] : [state, answer, decisionContext]
            : parameterCount == 3 ? [state, context, decisionContext] : [state, decisionContext];
        return (Decision<TCommand, TEvent>)Invoke(method, null, arguments)!;
    }

    public static async Task<object?> Call(StoredCall call, WorkMethodIndex index, IServiceProvider services, WorkDelivery delivery,
        CancellationToken cancellationToken)
    {
        var (method, serviceType) = Operation(call.Method, index);
        return await Call(call, method, serviceType, services, delivery, cancellationToken).ConfigureAwait(false);
    }

    internal static StoredCall DescribeCall(ServiceCall call, RetryPolicy policy, bool hasAnswer, string? description) =>
        new(RememberOperation(call, index: null, remember: false), [.. call.Arguments.Select(ToStoredArgument)],
            new StoredWorkOptions(default, policy.First, policy.Max, policy.Attempts ?? 0,
                Description: description, HasAnswer: hasAnswer));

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

    private static void Remember(ConcurrentDictionary<StoredMethod, MethodInfo> methods, StoredMethod reference, MethodInfo method)
    {
        if (!methods.GetOrAdd(reference, method).Equals(method))
            throw new InvalidOperationException($"Durable name '{reference.Name}' is ambiguous. Pin each method to a distinct name.");
    }

    // Service methods are rooted by Work.Call. Application code can root continuation metadata when trimming.
    // slopwatch-ignore: SW002 Cold recovery resolves persisted method names with deliberate reflection and validates the signature.
    [UnconditionalSuppressMessage("Trimming", "IL2075",
        Justification = "Stored names identify methods already used by the application. A missing method fails recovery explicitly.")]
    private static MethodInfo Find(StoredMethod reference, bool operation)
    {
        var type = ResolveType(reference);
        var flags = operation ? BindingFlags.Instance | BindingFlags.Public
            : BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly;
        var matches = type.GetMethods(flags)
            .Where(method => !method.IsGenericMethod && Signature(method, pinned: false) == reference.Signature)
            .Where(method => operation
                ? !method.IsDefined(typeof(DurableOperationAttribute), inherit: false)
                : !method.IsDefined(typeof(DurableContinuationAttribute), inherit: false))
            .Where(method => (operation ? WorkNames.Operation(type, method) : WorkNames.Continuation(method)) == reference.Name)
            .Take(2).ToArray();
        if (matches.Length == 1)
            return matches[0];
        throw Missing(reference, matches.Length == 0 ? "cannot be found" : "is ambiguous");
    }

    // slopwatch-ignore: SW002 Cold recovery resolves a persisted type name in loaded assemblies and checks for missing types.
    [UnconditionalSuppressMessage("Trimming", "IL2026",
        Justification = "Stored names are resolved only in loaded assemblies and fail explicitly if the application removed the type.")]
    internal static Type ResolveType(StoredMethod reference) =>
        AppDomain.CurrentDomain.GetAssemblies()
            .FirstOrDefault(assembly => assembly.GetName().Name == reference.Assembly)
            ?.GetType(reference.DeclaringType!) ?? throw Missing(reference, "cannot be found");

    private static InvalidOperationException Missing(StoredMethod reference, string problem) =>
        new($"Stored durable method '{reference.Name}' ({reference.DeclaringType}, {reference.Assembly}) {problem}. " +
            "Restore the method or update the stored work with an IReadEventAdapter.");
}

internal sealed record WorkTargetRoute(IActorRef Actor, Type Protocol, Type? Input = null, Type? Outcome = null,
    Action? ValidateStart = null, HeaderPropagation? Headers = null, bool IsTemporary = false)
{
    private static readonly ConditionalWeakTable<ActorSystem, ConcurrentDictionary<(bool Workflow, string Type), WorkTargetRoute>>
        Routes = new();

    public static void Register(ActorSystem system, bool workflow, string name, WorkTargetRoute route)
    {
        if (!Routes.GetOrCreateValue(system).TryAdd((workflow, name), route))
            throw new InvalidOperationException($"The durable work target '{name}' is hosted twice.");
    }

    public static WorkTargetRoute Get(ActorSystem system, bool workflow, string name)
    {
        if (Routes.GetOrCreateValue(system).TryGetValue((workflow, name), out var route))
            return route;
        var registration = workflow ? "WithDurableWorkflow" : "WithDurableEntity";
        throw new InvalidOperationException($"Durable work target '{name}' is missing. Host it using {registration}.");
    }

    public Task<object> Ask(string id, object command, ImmutableDictionary<string, string>? headers,
        CancellationToken cancellationToken) =>
        Actor.Ask<object>(new ShardingEnvelope(id, headers is null ? command : new Carried(command, headers)),
            cancellationToken);
}
