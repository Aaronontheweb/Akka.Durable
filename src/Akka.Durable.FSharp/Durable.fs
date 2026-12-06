namespace Akka.Durable.FSharp

open Akka
open Akka.Durable

/// Executes a computation from the start on each workflow replay.
type DurableBuilder internal () =
    member _.Return(value: 'T) = fun () -> value
    member _.Zero() = fun () -> ()
    member _.Delay(body: unit -> unit -> 'T) = fun () -> body () ()
    member _.Combine(first: unit -> unit, next: unit -> 'T) = fun () -> first (); next ()

    member _.Bind(operation: WorkflowAwait<'T>, next: 'T -> unit -> 'U) =
        fun () -> next (operation.ReadForReplay()) ()

    member this.Bind(operation: WorkflowCall<'T>, next: 'T -> unit -> 'U) =
        fun () -> this.Bind(operation.GetAwaiter(), next) ()

    member this.Bind(operation: WorkflowCall<Done>, next: unit -> unit -> 'U) =
        fun () -> this.Bind(operation.GetAwaiter(), fun _ -> next ()) ()

    member this.Bind(child: WorkflowHandle<'Signal, 'T>, next: 'T -> unit -> 'U) =
        fun () -> this.Bind(child.GetAwaiter(), next) ()

    member _.Bind(computation: Durable<'T>, next: 'T -> unit -> 'U) =
        fun () ->
            match computation.TryGetResult() with
            | true, value -> next value ()
            | false, _ -> raise (WorkflowSuspended())

    member this.ReturnFrom(operation: WorkflowAwait<'T>) = this.Bind(operation, this.Return)
    member this.ReturnFrom(operation: WorkflowCall<'T>) = this.Bind(operation, this.Return)
    member this.ReturnFrom(child: WorkflowHandle<'Signal, 'T>) = this.Bind(child, this.Return)
    member this.ReturnFrom(computation: Durable<'T>) = this.Bind(computation, this.Return)

    member _.While(condition: unit -> bool, body: unit -> unit) =
        fun () -> while condition () do body ()

    member _.For(values: seq<'T>, body: 'T -> unit -> unit) =
        fun () -> for value in values do body value ()

    member _.Run(body: unit -> 'T) =
        let mutable execution = DurableMethodBuilder<'T>.Create()
        try
            execution.SetResult(body ())
        with error ->
            execution.SetException(error)
        execution.Task

[<AutoOpen>]
module DurableExpression =
    let durable = DurableBuilder()
