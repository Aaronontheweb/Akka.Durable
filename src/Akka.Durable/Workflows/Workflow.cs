using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using Akka.Actor;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable;

/// <summary>A C# workflow replays its input and recorded answers from the beginning of Run.</summary>
[Obsolete("Durable await is removed in 0.2.0-beta.1. Use step workflows.")]
public abstract class Workflow<TInput, TSignal, TOutcome> : WorkflowBase<TInput, TSignal, TOutcome>
    where TInput : notnull where TSignal : IUnion where TOutcome : notnull
{
    /// <summary>Declares the address used to host and reference this workflow type.</summary>
    protected static WorkflowType<TInput, TSignal, TOutcome> Define<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TWorkflow>(string? name = null)
        where TWorkflow : Workflow<TInput, TSignal, TOutcome> =>
        DefineWorkflow<TWorkflow>(name);
}

/// <summary>Shared execution contract for workflow authoring APIs.</summary>
public abstract class WorkflowBase<TInput, TSignal, TOutcome>
    where TInput : notnull where TSignal : notnull where TOutcome : notnull
{
    protected abstract Durable<TOutcome> Run(TInput input, WorkflowContext<TSignal> ctx);

    internal static WorkflowType<TInput, TSignal, TOutcome> DefineWorkflow<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TWorkflow>(string? name = null)
        where TWorkflow : WorkflowBase<TInput, TSignal, TOutcome> =>
        new(new WorkflowTypeName(name ?? typeof(TWorkflow).FullName!),
            static services => ActivatorUtilities.CreateInstance<TWorkflow>(services), WorkflowHosting.Shard<TWorkflow>,
            typeof(TWorkflow), hasExplicitName: name is not null);

    internal bool Replay(TInput input, WorkflowContext<TSignal> context, out TOutcome outcome) =>
        context.Replay.Evaluate(Run(input, context), out outcome);
}

/// <summary>A typed workflow address. The name is part of the run's persistence ID.</summary>
public sealed class WorkflowType<TInput, TSignal, TOutcome>
    where TInput : notnull where TSignal : notnull where TOutcome : notnull
{
    internal WorkflowType(WorkflowTypeName name, Func<IServiceProvider, WorkflowBase<TInput, TSignal, TOutcome>> activate,
        HostWorkflowShard shard, Type implementationType, bool hasExplicitName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name.Value);
        (Name, Activate, Shard, ImplementationType, HasExplicitName) =
            (name, activate, shard, implementationType, hasExplicitName);
    }

    public WorkflowTypeName Name { get; }
    internal Func<IServiceProvider, WorkflowBase<TInput, TSignal, TOutcome>> Activate { get; }
    internal HostWorkflowShard Shard { get; }
    internal Type ImplementationType { get; }
    internal bool HasExplicitName { get; }

    public WorkflowTarget<TSignal> Of(WorkflowId id) => new(Name, id, HasExplicitName);

    public WorkflowRunRef<TInput, TSignal, TOutcome> Ref(ActorSystem system, WorkflowId id)
    {
        var route = WorkTargetRoute.Get(system, workflow: true, Name.Value);
        if (route.Outcome != typeof(TOutcome) || route.Input != typeof(TInput) || route.Protocol != typeof(TSignal))
            throw new InvalidOperationException($"Workflow '{Name.Value}' is hosted with a different protocol.");
        return new(id, route, route.Headers ?? HeaderPropagation.None, system);
    }

    public WorkItem Start(WorkflowId id, TInput input) => new TargetWork(Request(id, input), Retry.Default);

    /// <summary>Builds a start request for an entity effect that needs the workflow outcome.</summary>
    public WorkflowEffectStart<TOutcome> StartWithOutcome(WorkflowId id, TInput input) => new(Request(id, input));

    internal StartRequest Request(WorkflowId id, TInput input)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id.Value);
        ArgumentNullException.ThrowIfNull(input);
        return new(Name, id, input, typeof(TInput), HasExplicitName);
    }
}

/// <summary>The deadline won a wait.</summary>
public sealed record WorkflowDeadline(DateTimeOffset At);

/// <summary>A signal won a wait.</summary>
public sealed record WorkflowSignal<TSignal>(TSignal Signal);

/// <summary>The answer to a wait for a signal or a deadline.</summary>
public readonly union WorkflowWaitResult<TSignal>(WorkflowSignal<TSignal>, WorkflowDeadline);

/// <summary>The last permitted attempt of a workflow call failed.</summary>
public sealed record WorkflowCallFailure(string Error, DateTimeOffset At)
{
    public WorkGiveUpReason Reason => WorkGiveUpReason.RetriesExhausted;

    /// <summary>The total started attempts, when the stored answer includes the count.</summary>
    public int? Attempts { get; init; }
}

/// <summary>Replayed operations available to the workflow's Run method.</summary>
public sealed partial class WorkflowContext<TSignal> where TSignal : notnull
{
    internal WorkflowContext(WorkflowId id, WorkflowTypeName type, string persistenceId, WorkflowReplay replay) =>
        (Id, Type, _persistenceId, Replay) = (id, type, persistenceId, replay);

    private readonly string _persistenceId;

    public WorkflowId Id { get; }
    /// <summary>The stable delivery ID of the next step. A command can carry it as its idempotency key.</summary>
    public string StepId => $"{_persistenceId}/{Replay.NextStep}";
    internal WorkflowReplay Replay { get; }
    internal WorkflowTypeName Type { get; }

    /// <summary>The clock at this step. A replay uses the time already recorded here.</summary>
    public DateTimeOffset Now => Replay.Inline(new WorkflowStepKey("Now"), WorkflowAnswers.Value<DateTimeOffset>);

    internal WorkflowAwait<DateTimeOffset> ReadTime() =>
        Replay.Await(new WorkflowStepKey("Now"), WorkflowAnswers.Value<DateTimeOffset>);

    /// <summary>Consumes the next signal from the inbox.</summary>
    public WorkflowAwait<TSignal> Wait() => Replay.Await(new WorkflowStepKey("Wait"), WorkflowAnswers.Signal<TSignal>);

    /// <summary>Consumes the next signal or reaches the deadline.</summary>
    public WorkflowAwait<WorkflowWaitResult<TSignal>> Wait(DateTimeOffset until) =>
        Replay.Await<WorkflowWaitResult<TSignal>>(new WorkflowStepKey("WaitUntil"), step => step.AnswerKind switch
        {
            WorkflowAnswerKind.Signal => new WorkflowSignal<TSignal>(WorkflowAnswers.Signal<TSignal>(step)),
            WorkflowAnswerKind.Deadline => new WorkflowDeadline(step.At),
            _ => throw WorkflowAnswers.Incompatible(step, typeof(WorkflowWaitResult<TSignal>)),
        }, new WorkflowWait(until));

    /// <summary>Binds a typed entity address to the current workflow.</summary>
    public WorkflowEntityTarget<TCommand> Entity<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand>(EntityTarget<TCommand> entity) => new(entity, Replay);

    public WorkflowCall<TResult> Call<TResult>(Expression<Func<Task<TResult>>> call, UnboundedRetry? policy = null,
        [CallerArgumentExpression(nameof(call))] string? expression = null) =>
        new(Replay, ServiceCall.CaptureWorkflow(call), policy ?? Retry.Default, true, null, expression);

    public WorkflowCall<TResult> Call<TResult>(Expression<Func<Task<TResult>>> call, BoundedRetry policy,
        Func<WorkflowCallFailure, TResult> gaveUp, [CallerArgumentExpression(nameof(call))] string? expression = null) =>
        new(Replay, ServiceCall.CaptureWorkflow(call), policy, true,
            gaveUp ?? throw new ArgumentNullException(nameof(gaveUp)), expression);

    public WorkflowCall<Done> Call(Expression<Func<Task>> call, UnboundedRetry? policy = null,
        [CallerArgumentExpression(nameof(call))] string? expression = null) =>
        new(Replay, ServiceCall.CaptureWorkflow(call), policy ?? Retry.Default, false, null, expression);

    public WorkflowCall<Done> Call(Expression<Func<Task>> call, BoundedRetry policy,
        Func<WorkflowCallFailure, Done> gaveUp, [CallerArgumentExpression(nameof(call))] string? expression = null) =>
        new(Replay, ServiceCall.CaptureWorkflow(call), policy, false,
            gaveUp ?? throw new ArgumentNullException(nameof(gaveUp)), expression);
}

/// <summary>A service call that returns its committed answer on replay.</summary>
public sealed class WorkflowCall<TResult>
{
    private readonly WorkflowReplay _replay;
    private readonly ServiceCall _call;
    private readonly RetryPolicy _policy;
    private readonly bool _hasAnswer;
    private readonly Func<WorkflowCallFailure, TResult>? _gaveUp;
    private readonly string? _expression;
    private readonly string? _description;

    internal WorkflowCall(WorkflowReplay replay, ServiceCall call, RetryPolicy policy, bool hasAnswer,
        Func<WorkflowCallFailure, TResult>? gaveUp, string? expression, string? description = null) =>
        (_replay, _call, _policy, _hasAnswer, _gaveUp, _expression, _description) =
        (replay, call, policy, hasAnswer, gaveUp, expression, description);

    public WorkflowCall<TResult> Describe(string description)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(description);
        return new(_replay, _call, _policy, _hasAnswer, _gaveUp, _expression, description);
    }

    public WorkflowAwait<TResult> GetAwaiter()
    {
        var (key, request, description) = Operation();
        return _replay.Await(key, Read, request, description);
    }

    internal (WorkflowStepKey Key, WorkflowCallRequest Request, string? Description) Operation()
    {
        var stored = WorkflowCallRuntime.DescribeCall(_call, _policy, _hasAnswer, _description);
        var key = new WorkflowStepKey("Call", stored.Method.IsPinned ? null : WorkflowIdentity.TypeName(_call.ServiceType),
            $"{stored.Operation} {WorkflowCallRuntime.Signature(_call.Method, pinned: true)}", _expression);
        return (key, new WorkflowCallRequest(_call, stored, _hasAnswer ? typeof(TResult) : null), _description);
    }

    internal TResult Read(StoredWorkflowStep step)
    {
        if (step.AnswerKind == WorkflowAnswerKind.GaveUp && _gaveUp is not null)
            return _gaveUp(new WorkflowCallFailure(WorkflowAnswers.Read<string>(step, WorkflowAnswerKind.GaveUp), step.At)
                { Attempts = step.Attempts });
        if (!_hasAnswer && step.AnswerKind == WorkflowAnswerKind.Value && Done.Instance is TResult done)
            return step.EncodedAnswer is null ? done : throw WorkflowAnswers.Incompatible(step, typeof(Done));
        return WorkflowAnswers.Value<TResult>(step);
    }
}

/// <summary>A typed entity address that can be asked from a workflow.</summary>
public sealed class WorkflowEntityTarget<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand>
{
    private readonly EntityTarget<TCommand> _entity;
    private readonly WorkflowReplay _replay;

    internal WorkflowEntityTarget(EntityTarget<TCommand> entity, WorkflowReplay replay) => (_entity, _replay) = (entity, replay);

    public WorkflowAwait<TReply> Ask<TReply>(IReplies<TCommand, TReply> command,
        [CallerArgumentExpression(nameof(command))] string? expression = null) where TReply : notnull
    {
        var request = _entity.Request(command);
        var target = $"{Uri.EscapeDataString(request.Type.Value)}/{Uri.EscapeDataString(request.Id.Value)}";
        var operation = $"{WorkflowIdentity.TypeName(command.GetType())} -> {WorkflowIdentity.TypeName(typeof(TReply))}";
        return _replay.Await(new WorkflowStepKey("Ask", target, operation, expression), WorkflowAnswers.Value<TReply>, request);
    }
}

internal static class WorkflowIdentity
{
    internal static string TypeName(Type type) => $"{type.FullName}@{type.Assembly.GetName().Name}";
}

internal sealed record WorkflowWait(DateTimeOffset Until, ChildAddress? Child = null);
internal sealed record WorkflowCallRequest(ServiceCall Call, StoredCall Stored, Type? AnswerType);
internal sealed record WorkflowCallWait(int CallStep, DateTimeOffset? Until);
internal sealed record WorkflowCallStop;

internal static class WorkflowAnswers
{
    internal static T Value<T>(StoredWorkflowStep step) => Read<T>(step, WorkflowAnswerKind.Value);
    internal static T Signal<T>(StoredWorkflowStep step) => Read<T>(step, WorkflowAnswerKind.Signal);

    internal static T Read<T>(StoredWorkflowStep step, WorkflowAnswerKind kind)
    {
        var answer = step.ReadAnswer();
        if (step.AnswerKind == kind)
        {
            if (answer is T typed && answer is not IUnion { Value: null }) return typed;
            if (answer is null && default(T) is null && kind == WorkflowAnswerKind.Value) return default!;
        }
        throw Incompatible(step, typeof(T));
    }

    internal static WorkflowStepException Incompatible(StoredWorkflowStep step, Type expected) =>
        new(step.Step, step.Key, $"Workflow step {step.Step} ({step.Key}) recorded {step.AnswerKind} " +
            $"[{step.ReadAnswer()?.GetType()}] but expected {expected}. Adapt the step with an IReadEventAdapter.");
}
