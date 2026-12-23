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

Create a C# bridge project. The generator in `Akka.Serialization.V2` reads the types from the F# assembly. Set `AkkaVersion` to the Akka.NET version that `Aaron.Akka.Durable` depends on. NuGet lists it under the package's dependencies.

```xml
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <TargetFramework>net11.0</TargetFramework>
  </PropertyGroup>
  <ItemGroup>
    <ProjectReference Include="../PaymentProtocol/PaymentProtocol.fsproj" />
    <PackageReference Include="Akka.Serialization.V2" Version="$(AkkaVersion)" />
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
                    on.Signal<Paid>(fun _ paid ctx -> ctx.Go(ConfirmingPayment { Receipt = paid.Receipt }))
                      .Wake(fun waiting ctx -> ctx.Finish(PaymentFinished { Confirmation = waiting.Payment }))))
                .Step<Confirming>(
                    enter = (fun step -> Work.Issue { Receipt = step.Receipt }),
                    on = (fun on ->
                        on.Answer<PaymentConfirmed>(fun _ answer ctx ->
                            ctx.Finish(PaymentFinished { Confirmation = answer.Confirmation }))
                          .Ignore<Paid>()))),
        effects = (fun effects ->
            effects.Effect(
                (fun (_: EffectContext) (receipts: Receipts) (effect: ConfirmPayment) -> receipts.Confirm(effect.Receipt)),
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

`Step<Confirming>` gives F# the types of `step` and `on`. Pass a union case to `Go`, `Stay` and `Finish`. The case names the record, so F# needs no annotation when records share field names. The host reads the case to check which steps a rule can enter. The effect lambda names its service and effect types so F# selects the intended `Effect` overload.

The step engine stores the case records. The step, signal, answer and outcome unions give the definition its types.

V2 supports public reference and struct unions, including recursive unions. Records and unions can nest. Supported field types include `option`, `voption`, `Result`, `unit`, tuples, lists, sets and maps. Union case names and field positions are part of the stored format. Keep both stable and append new case fields at the end. Keep each numbered record field at its original index. See [Serializing F# types](https://github.com/akkadotnet/akka.net/blob/dev/docs/articles/serialization/fsharp.md).

F# union protocols use compiler metadata on the standard .NET runtime. Preserve that metadata if you publish with trimming. Native AOT does not support these protocols.
