# Write a workflow in F#

Part of the [Akka.Durable guide](../README.md#guide).

Reference the `Aaron.Akka.Durable.FSharp` package and open `Akka.Durable.FSharp`. Derive from `FSharpWorkflow` and write `Run` with `durable { }`. Use ordinary F# records and discriminated unions for the workflow protocol.

```fsharp
open System
open System.Threading.Tasks
open Akka.Durable.FSharp

type InvoiceInput = { DueAt: DateTimeOffset }

type InvoiceSignal =
    | Paid of paymentId: string
    | Cancel of reason: string

type InvoiceOutcome =
    | Settled of receipt: string
    | Cancelled of reason: string
    | Overdue

type IReceipts =
    abstract Confirm: paymentId: string -> Task<string>

type AwaitPayment(receipts: IReceipts) =
    inherit FSharpWorkflow<InvoiceInput, InvoiceSignal, InvoiceOutcome>()

    static let definition = AwaitPayment.Define<AwaitPayment>("await-payment")
    static member Definition = definition

    override _.Run(input: InvoiceInput, ctx: FSharpWorkflowContext<InvoiceSignal>) = durable {
        let! result = ctx.Wait(input.DueAt)
        match result with
        | WaitResult.Signal (Paid paymentId) ->
            let! receipt = ctx.Call(fun () -> receipts.Confirm(paymentId))
            return Settled receipt
        | WaitResult.Signal (Cancel reason) -> return Cancelled reason
        | WaitResult.Deadline _ -> return Overdue
    }
```

Register the service in DI. Host the definition with `akka.WithFSharpWorkflow(AwaitPayment.Definition)`. Configure a journal and Akka.Reminders as shown in [Workflows](workflows.md#define-and-host-a-run). Use `Definition.Ref(system, id)` to start, signal or inspect the run.

## Use durable operations

Use `let!` with `ctx.Call`, a typed entity `Ask`, `ctx.Now`, `ctx.Wait` or a child handle. `ctx.Wait()` returns the signal union. A timed wait returns `WaitResult`. A timed child wait returns `ChildWaitResult` with child, signal and deadline cases. Use exhaustive `match` expressions over those results.

Use `let child = ctx.Start(...)` and `let! outcome = child`. Start more than one child before awaiting their outcomes to run them together. Use `ctx.WhenAll` to join them in handle order. Use `do!` for a service call that returns `Task` or `Task<unit>`. The builder also supports `return`, `return!`, conditionals and loops. Keep loop conditions and sequences pure because the workflow replays them.

The F# compiler rejects a raw `Task`, `Async<_>` or other foreign awaitable bound inside `durable`. Keep such awaits inside services. The builder omits `try/finally` and `use` because replay suspends the computation and starts it again. Put cleanup that performs I/O in a service or make it an explicit durable step.

A service call records the shape of the quoted expression for replay checks. Captured variables contribute their names. Their runtime values stay out of that identity. Keep the call shape stable for inputs already in the journal.

## Bind payloads

`WithFSharpWorkflow` binds public F# records and unions for the input, signals and outcome. For extra F# records or unions passed to or returned by a service, list the types in the same registration.

```fsharp
akka.WithFSharpWorkflow(Checkout.Definition,
    callPayloads = [| typeof<ChargeRequest>; typeof<ChargeAnswer> |])
```

The host validates the registered types and their data fields at startup. Use records, unions, tuples, arrays, F# lists, maps, sets and scalar fields. A type the host cannot store is named in the error. If a call reaches an unregistered F# payload, the workflow fails at that step before it invokes the service. A call's request is still derived from replay. The journal stores its answer.

The F# package uses System.Text.Json with the F# record and union converter. The serializer reads only types registered with the host. The stored format uses assembly simple names, type names, union cases and record fields. Keep those names and shapes readable by the next version. The F# package uses reflection on the standard .NET runtime.
