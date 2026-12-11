# Write a workflow in F#

Part of the [Akka.Durable guide](../README.md#guide).

## Define, host and test a step workflow

Reference `Aaron.Akka.Durable`. Use a discriminated union with one record per case. Give each record its own manifest. Use `NoMessage` for a protocol with no cases.

This workflow waits for a payment. A payment signal moves it to a step that confirms the receipt. If the wait expires first, the wake finishes the run.

Put the protocol in a separate F# class library called `PaymentProtocol`. Reference `Aaron.Akka.Durable` from it.

```fsharp
module PaymentProtocol

open Akka.Serialization.V2

type IPaymentPayload = interface end

[<AkkaSerializable(Manifest = "fsharp-waiting-step-v1")>]
type Waiting =
    { [<AkkaField(1)>] Payment: string }
    interface IPaymentPayload

[<AkkaSerializable(Manifest = "fsharp-paid-signal-v1")>]
type Paid =
    { [<AkkaField(1)>] Receipt: string }
    interface IPaymentPayload

[<AkkaSerializable(Manifest = "fsharp-confirming-step-v1")>]
type Confirming =
    { [<AkkaField(1)>] Receipt: string }
    interface IPaymentPayload

[<AkkaSerializable(Manifest = "fsharp-confirm-payment-v1")>]
type ConfirmPayment =
    { [<AkkaField(1)>] Receipt: string }
    interface IPaymentPayload

[<AkkaSerializable(Manifest = "fsharp-payment-confirmed-v1")>]
type PaymentConfirmed =
    { [<AkkaField(1)>] Confirmation: string }
    interface IPaymentPayload

[<AkkaSerializable(Manifest = "fsharp-payment-result-v1")>]
type PaymentResult =
    { [<AkkaField(1)>] Confirmation: string }
    interface IPaymentPayload

type Step = WaitingForPayment of Waiting | ConfirmingPayment of details: Confirming
type Signal = PaymentReceived of receipt: Paid
type Answer = ConfirmationReceived of PaymentConfirmed
[<Struct>]
type Outcome = PaymentFinished of PaymentResult
```

Create a C# bridge project. The generator in `Akka.Serialization.V2` reads the types from the F# assembly.

```xml
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <TargetFramework>net11.0</TargetFramework>
  </PropertyGroup>
  <ItemGroup>
    <ProjectReference Include="../PaymentProtocol/PaymentProtocol.fsproj" />
    <PackageReference Include="Akka.Serialization.V2" Version="1.6.0-beta9" />
  </ItemGroup>
</Project>
```

```csharp
using Akka.Serialization.V2;
using static PaymentProtocol;

[AkkaSerializer<IPaymentPayload>("fsharp-payment", 22564)]
public sealed partial class PaymentSerializer : AkkaSerializer;
```

Reference the bridge from the F# application. Register the generated factory when you configure the host.

```fsharp
module PaymentWorkflow

open System
open System.Threading.Tasks
open Akka.Actor
open Akka.Durable
open Akka.Hosting
open Akka.Persistence.Hosting
open Akka.Serialization
open Microsoft.Extensions.DependencyInjection
open Microsoft.Extensions.Hosting
open PaymentProtocol

type Receipts() =
    member _.Confirm(receipt: string) = Task.FromResult(receipt)

let definition =
    StepWorkflow<Step, Signal, Answer, Outcome>(
        WorkflowName "fsharp-payment",
        steps = (fun steps ->
            steps.Step<Waiting>(
                wait = (fun _ -> TimeSpan.FromHours 1.),
                on = (fun on ->
                    on.Signal<Paid>(fun _ paid ctx -> ctx.Go ({ Receipt = paid.Receipt }: Confirming))
                      .Wake(fun waiting ctx -> ctx.Finish ({ Confirmation = waiting.Payment }: PaymentResult))))
                .Step<Confirming>(
                    enter = (fun step -> Work.Issue { Receipt = step.Receipt }),
                    on = (fun on ->
                        on.Answer<PaymentConfirmed>(fun _ answer ctx ->
                            ctx.Finish ({ Confirmation = answer.Confirmation }: PaymentResult))
                          .Ignore<Paid>()))),
        effects = (fun effects ->
            effects.Effect(
                (fun (receipts: Receipts) (effect: ConfirmPayment) -> receipts.Confirm(effect.Receipt)),
                answer = (fun _ confirmation -> ConfirmationReceived { Confirmation = confirmation }))))

let createHost () =
    let builder = Host.CreateApplicationBuilder()
    builder.Services.AddSingleton<Receipts>() |> ignore
    builder.Services.AddAkka("fsharp-steps", fun akka ->
        akka.WithInMemoryJournal()
            .WithDurableEntityReminders()
            .WithCustomSerializer(Func<ExtendedActorSystem, SerializerDetails>(PaymentSerializer.CreateSerializerDetails))
            .WithStepWorkflow(definition) |> ignore) |> ignore
    builder.Build()
```

Use the same definition in a scenario test.

```fsharp
open Akka.Durable.TestKit
open PaymentProtocol
open PaymentWorkflow
open Xunit

[<Fact>]
let ``a paid signal enters confirmation and the answer finishes the run`` () =
    let initial = WaitingForPayment { Payment = "payment" }
    let paid = PaymentReceived { Receipt = "receipt" }
    let confirming = ConfirmingPayment { Receipt = "receipt" }
    let scenario = StepScenario.For(definition)
    scenario.Given(initial).WhenSignal(paid).ThenMovedTo(confirming) |> ignore
    scenario.Given(confirming).WhenAnswer(ConfirmationReceived { Confirmation = "receipt" })
        .ThenFinishedWith(PaymentFinished { Confirmation = "receipt" }) |> ignore
```

Add `Microsoft.Extensions.Hosting` for the host, `Akka.Persistence.Hosting` for the in-memory journal and `Aaron.Akka.Durable.TestKit` for the scenario. Call `createHost()` and start the host before resolving a run with `definition.Ref(system, id)`. Pass the first case to `run.Start(WaitingForPayment { Payment = "payment" }, ct)`.

`Step<Confirming>` gives F# the types of `step` and `on`. The annotations on the records passed to `Go` and `Finish` select the intended record when field names are shared. Those methods accept any record type. The effect lambda names its service and effect types so F# selects the intended `Effect` overload.

The step engine stores the case records. The step, signal, answer and outcome unions give the definition its types.

V2 supports public reference and struct unions, including recursive unions. Records and unions can nest. Supported field types include `option`, `voption`, `Result`, `unit`, tuples, lists, sets and maps. Union case names and field positions are part of the stored format. Keep both stable and append new case fields at the end. Keep each numbered record field at its original index. See [Serializing F# types](https://github.com/akkadotnet/akka.net/blob/1.6.0-beta9/docs/articles/serialization/fsharp.md).

F# union protocols use compiler metadata on the standard .NET runtime. Preserve that metadata if you publish with trimming. Native AOT does not support these protocols.

## Durable await (obsolete)

Durable await and the `Aaron.Akka.Durable.FSharp` package are removed in 0.2.0-beta.1. Use step workflows for new runs.

Open `Akka.Durable.FSharp`. Derive from `FSharpWorkflow` and write `Run` with `durable { }`. Use ordinary F# records and discriminated unions for the workflow protocol.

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

### Use durable operations

Use `let!` with `ctx.Call`, a typed entity `Ask`, `ctx.Now`, `ctx.Wait` or a child handle. `ctx.Wait()` returns the signal union. A timed wait returns `WaitResult`. A timed child wait returns `ChildWaitResult` with child, signal and deadline cases. Use exhaustive `match` expressions over those results.

Use `let child = ctx.Start(...)` and `let! outcome = child`. Start more than one child before awaiting their outcomes to run them together. Use `ctx.WhenAll` to join them in handle order. Use `do!` for a service call that returns `Task` or `Task<unit>`. The builder also supports `return`, `return!`, conditionals and loops. Keep loop conditions and sequences pure because the workflow replays them.

The F# compiler rejects a raw `Task`, `Async<_>` or other foreign awaitable bound inside `durable`. Keep such awaits inside services. The builder omits `try/finally` and `use` because replay suspends the computation and starts it again. Put cleanup that performs I/O in a service or make it an explicit durable step.

A service call records the shape of the quoted expression for replay checks. Captured variables contribute their names. Their runtime values stay out of that identity. Keep the call shape stable for inputs already in the journal.

### Bind payloads

`WithFSharpWorkflow` binds public F# records and unions for the input, signals and outcome. List extra F# records or unions that a service takes or returns in the `callPayloads` argument.

The host validates the registered types and their data fields at startup. Use records, unions, tuples, arrays, F# lists, maps, sets and scalar fields. A type the host cannot store is named in the error. If a call reaches an unregistered F# payload, the workflow fails at that step before it invokes the service. A call's request is still derived from replay. The journal stores its answer.

The F# package uses System.Text.Json with the F# record and union converter. The serializer reads only types registered with the host. The stored format uses assembly simple names, type names, union cases and record fields. Keep those names and shapes readable by the next version. The F# package uses reflection on the standard .NET runtime.
