namespace Akka.Durable.FSharp

open System
open System.Diagnostics.CodeAnalysis
open System.Linq.Expressions
open System.Threading.Tasks
open Akka
open Akka.Durable
open Microsoft.FSharp.Linq.RuntimeHelpers
open Microsoft.FSharp.Quotations
open Microsoft.FSharp.Quotations.ExprShape
open Microsoft.FSharp.Quotations.Patterns

module private CallExpression =
    let rec private withoutCapturedValues expression =
        match expression with
        | ValueWithName(_, valueType, name) -> Expr.Var(Var(name, valueType))
        | ShapeVar _ -> expression
        | ShapeLambda(variable, body) -> Expr.Lambda(variable, withoutCapturedValues body)
        | ShapeCombination(shape, arguments) ->
            RebuildShapeCombination(shape, List.map withoutCapturedValues arguments)

    let capture<'Delegate, 'Result when 'Delegate :> Delegate> (call: Expr<unit -> 'Result>) =
        match call with
        | Lambda(_, body) ->
            let converted = LeafExpressionConverter.QuotationToExpression(Expr.NewDelegate(typeof<'Delegate>, [], body))
            converted :?> Expression<'Delegate>, (withoutCapturedValues body).ToString()
        | _ -> invalidArg "call" "Use a direct call to a registered service, for example ctx.Call(fun () -> service.Lookup(id))."

[<RequireQualifiedAccess>]
type WaitResult<'Signal> =
    | Signal of 'Signal
    | Deadline of DateTimeOffset

[<RequireQualifiedAccess>]
type ChildWaitResult<'Signal, 'Outcome> =
    | Child of 'Outcome
    | Signal of 'Signal
    | Deadline of DateTimeOffset

[<RequireQualifiedAccess>]
type CallWaitResult<'Signal, 'Answer> =
    | Answered of 'Answer
    | Signal of 'Signal
    | Deadline of DateTimeOffset

/// Typed operations for an F# workflow. Wait results are ordinary F# discriminated unions.
type FSharpWorkflowContext<'Signal when 'Signal : not null> internal (context: WorkflowContext<'Signal>) =
    member _.Id = context.Id
    member _.StepId = context.StepId
    member _.Now = context.ReadTime()
    member _.Wait() = context.Wait()

    member _.Wait(until: DateTimeOffset) =
        context.Wait(until).Map(fun result ->
            match result.Value with
            | :? WorkflowSignal<'Signal> as signal -> WaitResult.Signal signal.Signal
            | :? WorkflowDeadline as deadline -> WaitResult.Deadline deadline.At
            | _ -> invalidOp "The runtime returned an invalid workflow wait result.")

    member _.Wait(child: WorkflowHandle<'ChildSignal, 'Outcome>, until: DateTimeOffset) =
        context.Wait(child, until).Map(fun result ->
            match result.Value with
            | :? WorkflowChildOutcome<'Outcome> as finished -> ChildWaitResult.Child finished.Outcome
            | :? WorkflowSignal<'Signal> as signal -> ChildWaitResult.Signal signal.Signal
            | :? WorkflowDeadline as deadline -> ChildWaitResult.Deadline deadline.At
            | _ -> invalidOp "The runtime returned an invalid workflow child wait result.")

    member _.Wait(call: WorkflowCallHandle<'Answer>, ?until: DateTimeOffset) =
        context.Wait(call, Option.toNullable until).Map(fun result ->
            match result.Value with
            | :? WorkflowCallAnswered<'Answer> as answered -> CallWaitResult.Answered answered.Answer
            | :? WorkflowSignal<'Signal> as signal -> CallWaitResult.Signal signal.Signal
            | :? WorkflowDeadline as deadline -> CallWaitResult.Deadline deadline.At
            | _ -> invalidOp "The runtime returned an invalid workflow call wait result.")

    member _.WhenAll([<ParamArray>] children: WorkflowHandle<'ChildSignal, 'Outcome> array) =
        context.WhenAll(children)

    member _.Start(workflow: WorkflowType<'Input, 'ChildSignal, 'Outcome>, input: 'Input) =
        context.Start(workflow, input)

    member _.Start([<ReflectedDefinition>] call: Expr<unit -> Task<'T>>, ?policy: UnboundedRetry) =
        let expression, identity = CallExpression.capture<Func<Task<'T>>, Task<'T>> call
        context.Start(expression, Option.toObj policy, identity)

    member _.Start([<ReflectedDefinition>] call: Expr<unit -> Task<'T>>, policy: BoundedRetry,
                   gaveUp: Func<WorkflowCallFailure, 'T>) =
        let expression, identity = CallExpression.capture<Func<Task<'T>>, Task<'T>> call
        context.Start(expression, policy, gaveUp, identity)

    member _.Start([<ReflectedDefinition>] call: Expr<unit -> Task>, ?policy: UnboundedRetry) =
        let expression, identity = CallExpression.capture<Func<Task>, Task> call
        context.Start(expression, Option.toObj policy, identity)

    member _.Start([<ReflectedDefinition>] call: Expr<unit -> Task>, policy: BoundedRetry,
                   gaveUp: Func<WorkflowCallFailure, Done>) =
        let expression, identity = CallExpression.capture<Func<Task>, Task> call
        context.Start(expression, policy, gaveUp, identity)

    member _.Entity<[<DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)>] 'Command>(entity: EntityTarget<'Command>) =
        context.Entity(entity)

    member _.Call([<ReflectedDefinition>] call: Expr<unit -> Task<'T>>, ?policy: UnboundedRetry) =
        let expression, identity = CallExpression.capture<Func<Task<'T>>, Task<'T>> call
        context.Call(expression, Option.toObj policy, identity)

    member _.Call([<ReflectedDefinition>] call: Expr<unit -> Task<'T>>, policy: BoundedRetry,
                  gaveUp: Func<WorkflowCallFailure, 'T>) =
        let expression, identity = CallExpression.capture<Func<Task<'T>>, Task<'T>> call
        context.Call(expression, policy, gaveUp, identity)

    member _.Call([<ReflectedDefinition>] call: Expr<unit -> Task>, ?policy: UnboundedRetry) =
        let expression, identity = CallExpression.capture<Func<Task>, Task> call
        context.Call(expression, Option.toObj policy, identity)

    member _.Call([<ReflectedDefinition>] call: Expr<unit -> Task>, policy: BoundedRetry,
                  gaveUp: Func<WorkflowCallFailure, Done>) =
        let expression, identity = CallExpression.capture<Func<Task>, Task> call
        context.Call(expression, policy, gaveUp, identity)

/// Author a hosted durable workflow with an F# computation expression.
[<AbstractClass>]
type FSharpWorkflow<'Input, 'Signal, 'Outcome when 'Input : not null and 'Signal : not null and 'Outcome : not null>() =
    inherit WorkflowBase<'Input, 'Signal, 'Outcome>()

    abstract member Run: 'Input * FSharpWorkflowContext<'Signal> -> Durable<'Outcome>

    override this.Run(input, context: WorkflowContext<'Signal>) =
        this.Run(input, FSharpWorkflowContext(context))

    // Only this assembly can call the core factory through InternalsVisibleTo.
    [<NoCompilerInlining; Obsolete("Durable await is removed in 0.2.0-beta.1. Use step workflows.")>]
    static member Define<'Workflow when 'Workflow :> FSharpWorkflow<'Input, 'Signal, 'Outcome>>(name: string) =
        WorkflowBase<'Input, 'Signal, 'Outcome>.DefineWorkflow<'Workflow>(name)
