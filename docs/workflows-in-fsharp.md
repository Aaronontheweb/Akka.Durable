# Write a workflow in F#

Durable await is obsolete and is removed in 0.2.0-beta.1. New F# step workflows use the core package. [Define a step workflow in F#](#define-a-step-workflow-in-f).

Part of the [Akka.Durable guide](../README.md#guide).

The durable await example uses the `Aaron.Akka.Durable.FSharp` package, which is removed in 0.2.0-beta.1. Open `Akka.Durable.FSharp`. Derive from `FSharpWorkflow` and write `Run` with `durable { }`. Use ordinary F# records and discriminated unions for the workflow protocol.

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

## Define a step workflow in F#

Reference `Aaron.Akka.Durable` and open `Akka.Durable`. Use a discriminated union with one record per case. Each case uses a different record type. Give each record its own manifest. Use `NoMessage` when the workflow has no signals or no work answers.

```fsharp
open System
open System.Threading.Tasks
open Akka.Durable
open Akka.Serialization.V2

[<AkkaSerializable(Manifest = "payment-waiting-v1")>]
type Waiting = { Payment: string }

[<AkkaSerializable(Manifest = "payment-paid-v1")>]
type Paid = { Receipt: string }

[<AkkaSerializable(Manifest = "payment-confirming-v1")>]
type Confirming = { Receipt: string }

[<AkkaSerializable(Manifest = "payment-confirm-v1")>]
type ConfirmPayment = { Receipt: string }

[<AkkaSerializable(Manifest = "payment-confirmed-v1")>]
type Confirmed = { Confirmation: string }

[<AkkaSerializable(Manifest = "payment-result-v1")>]
type PaymentResult = { Confirmation: string }

type Step = WaitingForPayment of Waiting | ConfirmingPayment of Confirming
type Signal = PaymentReceived of Paid
type Answer = PaymentConfirmed of Confirmed
type Outcome = PaymentFinished of PaymentResult

type IReceipts =
    abstract Confirm: receipt: string -> Task<string>

let definition =
    StepWorkflow<Step, Signal, Answer, Outcome>(
        WorkflowName "payment",
        steps = (fun steps ->
            steps.Step<Waiting>(
                wait = (fun _ -> TimeSpan.FromHours 1.),
                on = (fun on ->
                    on.Signal<Paid>(fun _ paid ctx -> ctx.Go ({ Receipt = paid.Receipt }: Confirming))
                      .Wake(fun waiting ctx -> ctx.Finish ({ Confirmation = waiting.Payment }: PaymentResult))))
                .Step<Confirming>(
                    enter = (fun (step: Confirming) -> Work.Issue ({ Receipt = step.Receipt }: ConfirmPayment)),
                    on = (fun (on: StepHandlers<Confirming>) ->
                        on.Answer<Confirmed>(fun _ answer ctx ->
                            ctx.Finish ({ Confirmation = answer.Confirmation }: PaymentResult))
                          .Ignore<Paid>()))),
        effects = (fun effects ->
            effects.Effect(
                (fun (receipts: IReceipts) (effect: ConfirmPayment) -> receipts.Confirm(effect.Receipt)),
                answer = (fun _ receipt -> PaymentConfirmed { Confirmation = receipt }))))
```

Register the service in DI and host the definition with `builder.WithStepWorkflow(definition)`. Bind the payload records with `WithCustomSerializer`, as shown for [F# entities](entities-in-fsharp.md). Pass the first case as the input, for example `run.Start(WaitingForPayment { Payment = "payment-42" }, ct)`.

F# union protocols use compiler metadata on the standard .NET runtime. Preserve that metadata if you publish with trimming. Native AOT does not support these protocols.
