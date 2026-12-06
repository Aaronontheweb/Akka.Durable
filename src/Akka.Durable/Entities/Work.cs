using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;

namespace Akka.Durable;

/// <summary>Work that a decision can record and send after its events commit.</summary>
public abstract record WorkItem
{
    private protected WorkItem() { }

    public string? Description { get; private protected init; }

    /// <summary>Sets the text reported when attempts keep failing.</summary>
    public virtual WorkItem Describe(string description)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(description);
        return this with { Description = description };
    }

    internal abstract WorkRequest Request { get; }
    internal abstract RetryPolicy Policy { get; }
    internal virtual Continuations Continuations => default;
}

/// <summary>Work whose continuations use the entity's state, command and event types.</summary>
public sealed record Work<TState, TCommand, TEvent> : WorkItem
{
    private Work(WorkRequest request, RetryPolicy policy, Continuations continuations)
    {
        Request = request;
        Policy = policy;
        Continuations = continuations;
    }

    internal override WorkRequest Request { get; }
    internal override RetryPolicy Policy { get; }
    internal override Continuations Continuations { get; }

    public override Work<TState, TCommand, TEvent> Describe(string description)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(description);
        return this with { Description = description };
    }

    public static Work<TState, TCommand, TEvent> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService, TResult, TWith>(
        Expression<Func<TService, Task<TResult>>> call, BoundedRetry policy, TWith with,
        Func<TState, TResult, TWith, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> then,
        Func<TState, TWith, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> gaveUp,
        Func<TState, TWith, bool>? @while = null, DateTimeOffset? notAfter = null) =>
        CreateCall(typeof(TService), call, policy, with, then, RequireGiveUp(gaveUp), @while, notAfter);

    public static Work<TState, TCommand, TEvent> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService, TResult, TWith>(
        Expression<Func<TService, Task<TResult>>> call, BoundedRetry policy, TWith with,
        Func<TState, TResult, TWith, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> then,
        Func<TState, WorkGiveUpReason, TWith, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> gaveUp,
        Func<TState, TWith, bool>? @while = null, DateTimeOffset? notAfter = null) =>
        CreateCall(typeof(TService), call, policy, with, then, RequireGiveUp(gaveUp), @while, notAfter, giveUpHasReason: true);

    public static Work<TState, TCommand, TEvent> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService, TResult, TWith>(
        Expression<Func<TService, Task<TResult>>> call, UnboundedRetry policy, TWith with,
        Func<TState, TResult, TWith, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> then,
        Func<TState, TWith, bool>? @while = null, DateTimeOffset? notAfter = null) =>
        CreateCall(typeof(TService), call, policy, with, then, null, @while, notAfter);

    public static Work<TState, TCommand, TEvent> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService, TResult, TWith>(
        Expression<Func<TService, Task<TResult>>> call, TWith with,
        Func<TState, TResult, TWith, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> then) =>
        Call(call, Retry.Default, with, then);

    public static Work<TState, TCommand, TEvent> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService, TResult>(
        Expression<Func<TService, Task<TResult>>> call, BoundedRetry policy,
        Func<TState, TResult, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> then,
        Func<TState, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> gaveUp,
        Func<TState, bool>? @while = null, DateTimeOffset? notAfter = null) =>
        CreateCall(typeof(TService), call, policy, null, then, RequireGiveUp(gaveUp), @while, notAfter);

    public static Work<TState, TCommand, TEvent> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService, TResult>(
        Expression<Func<TService, Task<TResult>>> call, BoundedRetry policy,
        Func<TState, TResult, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> then,
        Func<TState, WorkGiveUpReason, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> gaveUp,
        Func<TState, bool>? @while = null, DateTimeOffset? notAfter = null) =>
        CreateCall(typeof(TService), call, policy, null, then, RequireGiveUp(gaveUp), @while, notAfter, giveUpHasReason: true);

    public static Work<TState, TCommand, TEvent> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService, TResult>(
        Expression<Func<TService, Task<TResult>>> call,
        Func<TState, TResult, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> then,
        UnboundedRetry? policy = null) =>
        CreateCall(typeof(TService), call, policy ?? Retry.Default, null, then, null, null, null);

    public static Work<TState, TCommand, TEvent> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(
        Expression<Func<TService, Task>> call, UnboundedRetry? policy = null,
        Func<TState, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>>? then = null) =>
        CreateCall(typeof(TService), call, policy ?? Retry.Default, null, then, null, null, null, hasAnswer: false);

    public static Work<TState, TCommand, TEvent> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(
        Expression<Func<TService, Task>> call, BoundedRetry policy,
        Func<TState, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> gaveUp,
        Func<TState, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>>? then = null,
        Func<TState, bool>? @while = null, DateTimeOffset? notAfter = null) =>
        CreateCall(typeof(TService), call, policy, null, then, RequireGiveUp(gaveUp), @while, notAfter, hasAnswer: false);

    public static Work<TState, TCommand, TEvent> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(
        Expression<Func<TService, Task>> call, BoundedRetry policy,
        Func<TState, WorkGiveUpReason, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> gaveUp,
        Func<TState, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>>? then = null,
        Func<TState, bool>? @while = null, DateTimeOffset? notAfter = null) =>
        CreateCall(typeof(TService), call, policy, null, then, RequireGiveUp(gaveUp), @while, notAfter, hasAnswer: false, giveUpHasReason: true);

    public static Work<TState, TCommand, TEvent> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService, TWith>(
        Expression<Func<TService, Task>> call, BoundedRetry policy, TWith with,
        Func<TState, TWith, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> gaveUp,
        Func<TState, TWith, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>>? then = null,
        Func<TState, TWith, bool>? @while = null, DateTimeOffset? notAfter = null) =>
        CreateCall(typeof(TService), call, policy, with, then, RequireGiveUp(gaveUp), @while, notAfter, hasAnswer: false);

    public static Work<TState, TCommand, TEvent> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService, TWith>(
        Expression<Func<TService, Task>> call, BoundedRetry policy, TWith with,
        Func<TState, WorkGiveUpReason, TWith, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> gaveUp,
        Func<TState, TWith, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>>? then = null,
        Func<TState, TWith, bool>? @while = null, DateTimeOffset? notAfter = null) =>
        CreateCall(typeof(TService), call, policy, with, then, RequireGiveUp(gaveUp), @while, notAfter, hasAnswer: false, giveUpHasReason: true);

    public static Work<TState, TCommand, TEvent> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService, TWith>(
        Expression<Func<TService, Task>> call, UnboundedRetry policy, TWith with,
        Func<TState, TWith, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> then) =>
        CreateCall(typeof(TService), call, policy, with, then, null, null, null, hasAnswer: false);

    public static Work<TState, TCommand, TEvent> Ask<TTarget, TReply>(EntityTarget<TTarget> target,
        IReplies<TTarget, TReply> command, UnboundedRetry policy,
        Func<TState, TReply, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> then)
        where TReply : notnull =>
        new(target.Request(command), policy ?? throw new ArgumentNullException(nameof(policy)),
            Bind(null, then, null, null, null, hasAnswer: true));

    public static Work<TState, TCommand, TEvent> Ask<TTarget, TReply, TWith>(EntityTarget<TTarget> target,
        IReplies<TTarget, TReply> command, BoundedRetry policy, TWith with,
        Func<TState, TReply, TWith, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> then,
        Func<TState, TWith, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> gaveUp,
        Func<TState, TWith, bool>? @while = null, DateTimeOffset? notAfter = null)
        where TReply : notnull =>
        new(target.Request(command), policy ?? throw new ArgumentNullException(nameof(policy)),
            Bind(with, then, RequireGiveUp(gaveUp), @while, notAfter, hasAnswer: true));

    public static Work<TState, TCommand, TEvent> Ask<TTarget, TReply, TWith>(EntityTarget<TTarget> target,
        IReplies<TTarget, TReply> command, BoundedRetry policy, TWith with,
        Func<TState, TReply, TWith, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> then,
        Func<TState, WorkGiveUpReason, TWith, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> gaveUp,
        Func<TState, TWith, bool>? @while = null, DateTimeOffset? notAfter = null)
        where TReply : notnull =>
        new(target.Request(command), policy ?? throw new ArgumentNullException(nameof(policy)),
            Bind(with, then, RequireGiveUp(gaveUp), @while, notAfter, hasAnswer: true, giveUpHasReason: true));

    public static Work<TState, TCommand, TEvent> Ask<TTarget, TReply>(EntityTarget<TTarget> target,
        IReplies<TTarget, TReply> command, BoundedRetry policy,
        Func<TState, TReply, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> then,
        Func<TState, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> gaveUp)
        where TReply : notnull =>
        new(target.Request(command), policy ?? throw new ArgumentNullException(nameof(policy)),
            Bind(null, then, RequireGiveUp(gaveUp), null, null, hasAnswer: true));

    public static Work<TState, TCommand, TEvent> Ask<TTarget, TReply>(EntityTarget<TTarget> target,
        IReplies<TTarget, TReply> command, BoundedRetry policy,
        Func<TState, TReply, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> then,
        Func<TState, WorkGiveUpReason, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> gaveUp)
        where TReply : notnull =>
        new(target.Request(command), policy ?? throw new ArgumentNullException(nameof(policy)),
            Bind(null, then, RequireGiveUp(gaveUp), null, null, hasAnswer: true, giveUpHasReason: true));

    private static Work<TState, TCommand, TEvent> CreateCall(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] Type service,
        LambdaExpression call, RetryPolicy policy, object? context, Delegate? then, Delegate? gaveUp,
        Delegate? guard, DateTimeOffset? notAfter, bool hasAnswer = true, bool giveUpHasReason = false) =>
        new(new CallRequest(ServiceCall.Capture(service, call)), policy ?? throw new ArgumentNullException(nameof(policy)),
            Bind(context, then, gaveUp, guard, notAfter, hasAnswer, giveUpHasReason));

    private static Continuations Bind(object? context, Delegate? then, Delegate? gaveUp, Delegate? guard,
        DateTimeOffset? notAfter, bool hasAnswer, bool giveUpHasReason = false)
    {
        WorkNames.RequireNamedStatic(then, nameof(then));
        WorkNames.RequireNamedStatic(gaveUp, nameof(gaveUp));
        WorkNames.RequireNamedStatic(guard, "while");
        return new Continuations(typeof(TState), typeof(TCommand), typeof(TEvent), context,
            then?.Method, gaveUp?.Method, guard?.Method, notAfter, hasAnswer, giveUpHasReason);
    }

    private static Delegate RequireGiveUp(Delegate gaveUp) =>
        gaveUp ?? throw new ArgumentNullException(nameof(gaveUp), "Supply gaveUp: with a named static method.");
}

/// <summary>A typed address for building an ask from a decision.</summary>
public sealed class EntityTarget<TCommand>
{
    internal EntityTarget(EntityTypeName type, EntityId id) => (Type, Id) = (type, id);

    public EntityTypeName Type { get; }
    public EntityId Id { get; }

    public WorkItem Ask<TReply>(IReplies<TCommand, TReply> command, UnboundedRetry? policy = null)
        where TReply : notnull => new TargetWork(Request(command), policy ?? Retry.Default);

    internal AskRequest Request<TReply>(IReplies<TCommand, TReply> command) where TReply : notnull
    {
        ArgumentNullException.ThrowIfNull(command);
        return new AskRequest(Type, Id, command.ToCommand()!, typeof(TCommand), typeof(TReply));
    }
}

/// <summary>A typed address for building a signal from a decision.</summary>
public sealed class WorkflowTarget<TSignal>
{
    private readonly WorkflowTypeName _type;
    private readonly WorkflowId _id;

    internal WorkflowTarget(WorkflowTypeName type, WorkflowId id) => (_type, _id) = (type, id);

    public WorkItem Signal(TSignal signal)
    {
        ArgumentNullException.ThrowIfNull(signal);
        return new TargetWork(new SignalRequest(_type, _id, signal, typeof(TSignal)), Retry.Default);
    }
}

internal abstract record WorkRequest;
internal sealed record CallRequest(ServiceCall Call) : WorkRequest;
internal sealed record AskRequest(EntityTypeName Type, EntityId Id, object Command, Type CommandType, Type ReplyType) : WorkRequest;
internal sealed record SignalRequest(WorkflowTypeName Type, WorkflowId Id, object Signal, Type SignalType) : WorkRequest;
internal sealed record StartRequest(WorkflowTypeName Type, WorkflowId Id, object Input, Type InputType) : WorkRequest;

internal sealed record TargetWork(WorkRequest Target, RetryPolicy RetryPolicy) : WorkItem
{
    internal override WorkRequest Request => Target;
    internal override RetryPolicy Policy => RetryPolicy;
}

internal readonly record struct Continuations(Type? StateType, Type? CommandType, Type? EventType,
    object? Context, MethodInfo? Then, MethodInfo? GaveUp, MethodInfo? Guard, DateTimeOffset? NotAfter, bool HasAnswer, bool GiveUpHasReason);
