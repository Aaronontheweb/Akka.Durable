using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;

namespace Akka.Durable.Steps;

/// <summary>The time at which the run handles this arrival.</summary>
public readonly record struct StepContext(DateTimeOffset Now);

/// <summary>A decision to move, stay, or finish.</summary>
public abstract record Transition<TData, TOutcome>
{
    private protected Transition() { }

    public static implicit operator Transition<TData, TOutcome>(Stay<TData> stay) =>
        new StayTransition<TData, TOutcome>(stay.Data);

    public static implicit operator Transition<TData, TOutcome>(Finish<TOutcome> finish) =>
        new FinishTransition<TData, TOutcome>(finish.Outcome);
}

public readonly record struct Stay<TData>(TData Data);
public readonly record struct Finish<TOutcome>(TOutcome Outcome);

internal sealed record MoveTransition<TData, TOutcome>(Func<Step<TData, TOutcome>> Step, TData Data)
    : Transition<TData, TOutcome>;
internal sealed record StayTransition<TData, TOutcome>(TData Data) : Transition<TData, TOutcome>;
internal sealed record FinishTransition<TData, TOutcome>(TOutcome Outcome) : Transition<TData, TOutcome>;

public static class Go
{
    public static Transition<TData, TOutcome> To<TData, TOutcome>(Func<Step<TData, TOutcome>> step, TData data) =>
        new MoveTransition<TData, TOutcome>(step, data);

    public static Stay<TData> Stay<TData>(TData data) => new(data);

    public static Finish<TOutcome> Finish<TOutcome>(TOutcome outcome) => new(outcome);
}

/// <summary>Declare this type once in a using alias for the flow's data and outcome.</summary>
public sealed class Step<TData, TOutcome>
{
    internal delegate Transition<TData, TOutcome> Handle(TData data, object? arrival, StepContext context);

    internal Step(StepCall<TData>? call, Func<TData, StepContext, DateTimeOffset>? due, Handle then, Handle? gaveUp,
        ImmutableDictionary<Type, Handle>? signals = null) =>
        (ServiceCall, Due, OnAnswer, OnGiveUp, Signals) =
        (call, due, then, gaveUp, signals ?? ImmutableDictionary<Type, Handle>.Empty);

    internal StepCall<TData>? ServiceCall { get; }
    internal Func<TData, StepContext, DateTimeOffset>? Due { get; }
    internal Handle OnAnswer { get; }
    internal Handle? OnGiveUp { get; }
    internal ImmutableDictionary<Type, Handle> Signals { get; }

    public static CallStep<TData, TOutcome, TAnswer> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService, TAnswer>(
        Expression<Func<TService, TData, Task<TAnswer>>> call, RetryPolicy? policy = null,
        Func<TData, WorkGiveUpReason, StepContext, Transition<TData, TOutcome>>? gaveUp = null) =>
        new(new StepCall<TData>(typeof(TService), call, typeof(TAnswer), policy ?? Retry.Default),
            gaveUp is null ? null : (data, reason, context) => gaveUp(data, (WorkGiveUpReason)reason!, context));

    public static CallStep<TData, TOutcome, TAnswer> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService, TAnswer>(
        Expression<Func<TService, TData, Task<TAnswer>>> call, RetryPolicy policy,
        Func<TData, Transition<TData, TOutcome>> gaveUp) =>
        Call(call, policy, (data, _, _) => gaveUp(data));

    public static CallStep<TData, TOutcome> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(
        Expression<Func<TService, TData, Task>> call, RetryPolicy? policy = null,
        Func<TData, WorkGiveUpReason, StepContext, Transition<TData, TOutcome>>? gaveUp = null) =>
        new(new StepCall<TData>(typeof(TService), call, answerType: null, policy ?? Retry.Default),
            gaveUp is null ? null : (data, reason, context) => gaveUp(data, (WorkGiveUpReason)reason!, context));

    public static CallStep<TData, TOutcome> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(
        Expression<Func<TService, TData, Task>> call, RetryPolicy policy,
        Func<TData, Transition<TData, TOutcome>> gaveUp) =>
        Call(call, policy, (data, _, _) => gaveUp(data));

    public static WaitStep<TData, TOutcome> WaitUntil(Func<TData, DateTimeOffset> due) =>
        WaitUntil((data, _) => due(data));

    public static WaitStep<TData, TOutcome> WaitUntil(Func<TData, StepContext, DateTimeOffset> due) =>
        new(due ?? throw new ArgumentNullException(nameof(due)));

    public Step<TData, TOutcome> On<TSignal>(Func<TData, TSignal, StepContext, Transition<TData, TOutcome>> handler) =>
        new(ServiceCall, Due, OnAnswer, OnGiveUp, Signals.Add(typeof(TSignal), (d, s, c) => handler(d, (TSignal)s!, c)));

    public Step<TData, TOutcome> On<TSignal>(Func<TData, TSignal, Transition<TData, TOutcome>> handler) =>
        On<TSignal>((data, signal, _) => handler(data, signal));

    public Step<TData, TOutcome> Ignore<TSignal>() => On<TSignal>((data, _) => Go.Stay(data));

}

public sealed class CallStep<TData, TOutcome, TAnswer>
{
    private readonly StepCall<TData> _call;
    private readonly Step<TData, TOutcome>.Handle? _gaveUp;

    internal CallStep(StepCall<TData> call, Step<TData, TOutcome>.Handle? gaveUp) =>
        (_call, _gaveUp) = (call, gaveUp);

    public Step<TData, TOutcome> Then(Func<TData, TAnswer, StepContext, Transition<TData, TOutcome>> handler) =>
        new(_call, null, (data, answer, context) => handler(data, (TAnswer)answer!, context), _gaveUp);

    public Step<TData, TOutcome> Then(Func<TData, TAnswer, Transition<TData, TOutcome>> handler) =>
        Then((data, answer, _) => handler(data, answer));
}

public sealed class CallStep<TData, TOutcome>
{
    private readonly StepCall<TData> _call;
    private readonly Step<TData, TOutcome>.Handle? _gaveUp;

    internal CallStep(StepCall<TData> call, Step<TData, TOutcome>.Handle? gaveUp) =>
        (_call, _gaveUp) = (call, gaveUp);

    public Step<TData, TOutcome> Then(Func<TData, StepContext, Transition<TData, TOutcome>> handler) =>
        new(_call, null, (data, _, context) => handler(data, context), _gaveUp);

    public Step<TData, TOutcome> Then(Func<TData, Transition<TData, TOutcome>> handler) =>
        Then((data, _) => handler(data));
}

public sealed class WaitStep<TData, TOutcome>
{
    private readonly Func<TData, StepContext, DateTimeOffset> _due;

    internal WaitStep(Func<TData, StepContext, DateTimeOffset> due) => _due = due;

    public Step<TData, TOutcome> Then(Func<TData, StepContext, Transition<TData, TOutcome>> handler) =>
        new(null, _due, (data, _, context) => handler(data, context), null);

    public Step<TData, TOutcome> Then(Func<TData, Transition<TData, TOutcome>> handler) =>
        Then((data, _) => handler(data));
}

internal sealed class StepCall<TData>
{
    private readonly MethodCallExpression _call;
    private readonly ParameterExpression _data;

    public StepCall(Type service, LambdaExpression expression, Type? answerType, RetryPolicy policy)
    {
        _call = ServiceCall.DirectCall(expression, "Step.Call");
        _data = expression.Parameters[1];
        _ = ServiceCall.OperationName(service, _call.Method, "Step.Call");
        foreach (var argument in _call.Arguments)
        {
            var placeholder = argument is MemberExpression { Expression: null } member &&
                member.Member.DeclaringType == typeof(Durable);
            if (!placeholder && !IsStoredValue(argument))
                throw new ArgumentException("In Step.Call, use a value from the data, a constant or a request constructor. " +
                    "Pass Durable.Token and Durable.Delivery directly.", nameof(expression));
        }
        (Service, AnswerType, Policy) = (service, answerType, policy);
    }

    public Type Service { get; }
    public MethodInfo Method => _call.Method;
    public Type? AnswerType { get; }
    public RetryPolicy Policy { get; }

    public ServiceCall Bind(TData data)
    {
        var bound = (MethodCallExpression)new BindData(_data, Expression.Constant(data, typeof(TData))).Visit(_call);
        return ServiceCall.Capture(Service, bound);
    }

    private bool IsStoredValue(Expression expression) => expression switch
    {
        ConstantExpression => true,
        ParameterExpression parameter => parameter == _data,
        MemberExpression { Expression: { } owner } => IsStoredValue(owner),
        MemberExpression { Expression: null } member => member.Member.DeclaringType != typeof(Durable),
        UnaryExpression { NodeType: ExpressionType.Convert or ExpressionType.ConvertChecked, Method: null } conversion =>
            IsStoredValue(conversion.Operand),
        NewExpression value => value.Arguments.All(IsStoredValue),
        _ => false,
    };

    private sealed class BindData(ParameterExpression parameter, Expression value) : ExpressionVisitor
    {
        protected override Expression VisitParameter(ParameterExpression node) => node == parameter ? value : node;
    }
}
