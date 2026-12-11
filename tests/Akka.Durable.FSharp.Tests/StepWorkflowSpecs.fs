module Akka.Durable.FSharp.Tests.StepWorkflowSpecs

open System
open System.Collections.Immutable
open System.Reflection
open System.Text.Json
open System.Threading
open System.Threading.Tasks
open Akka.Actor
open Akka.Durable
open Akka.Durable.TestKit
open Akka.Hosting
open Akka.Persistence.Hosting
open Akka.Reminders
open Akka.Reminders.Storage
open Akka.Serialization
open Akka.Serialization.V2
open Microsoft.Extensions.Hosting
open Microsoft.Extensions.DependencyInjection
open Xunit

[<AkkaSerializable(Manifest = "fsharp-waiting-step-v1")>]
type Waiting = { Payment: string }

[<AkkaSerializable(Manifest = "fsharp-paid-signal-v1")>]
type Paid = { Receipt: string }

[<AkkaSerializable(Manifest = "fsharp-confirming-step-v1")>]
type Confirming = { Receipt: string }

[<AkkaSerializable(Manifest = "fsharp-confirm-payment-v1")>]
type ConfirmPayment = { Receipt: string }

[<AkkaSerializable(Manifest = "fsharp-payment-confirmed-v1")>]
type PaymentConfirmed = { Confirmation: string }

[<AkkaSerializable(Manifest = "fsharp-payment-result-v1")>]
type PaymentResult = { Confirmation: string }

type Step = WaitingForPayment of Waiting | ConfirmingPayment of details: Confirming
type Signal = PaymentReceived of receipt: Paid
type Answer = ConfirmationReceived of PaymentConfirmed
[<Struct>]
type Outcome = PaymentFinished of PaymentResult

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

type private PaymentSerializer(system: ExtendedActorSystem, types: Type array) =
    inherit SerializerWithStringManifest(system)

    let manifests =
        types |> Seq.map (fun payload ->
            let attribute = nonNull (payload.GetCustomAttribute<AkkaSerializableAttribute>())
            payload, nonNull attribute.Manifest) |> dict
    let payloads = manifests |> Seq.map (fun entry -> entry.Value, entry.Key) |> dict

    override _.Identifier = 22564
    override _.Manifest(value) = manifests[value.GetType()]
    override _.ToBinary(value) = JsonSerializer.SerializeToUtf8Bytes(value, value.GetType())
    override _.FromBinary(bytes: byte array, manifest: string) = JsonSerializer.Deserialize(bytes, payloads[manifest])

[<Fact>]
let ``a hosted FSharp constructor workflow stores a wait and finishes after a signal and work answer`` () = task {
    use bound = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken)
    bound.CancelAfter(TimeSpan.FromSeconds 15.)
    let ct = bound.Token
    let builder = Host.CreateApplicationBuilder()
    let store = InMemoryReminderStorage()
    let payloads =
        [| typeof<Waiting>; typeof<Paid>; typeof<Confirming>; typeof<ConfirmPayment>
           typeof<PaymentConfirmed>; typeof<PaymentResult> |]
    builder.Services.AddSingleton<Receipts>() |> ignore
    builder.Services.AddAkka("fsharp-steps", fun akka ->
        akka.WithInMemoryJournal()
            .WithDurableEntityReminders(fun reminders -> reminders.WithStorage(store) |> ignore)
            .AddHocon("akka.actor.serialize-messages = on", HoconAddMode.Prepend)
            .WithCustomSerializer(Func<ExtendedActorSystem, SerializerDetails>(fun system ->
                SerializerDetails.Create("fsharp-payment", PaymentSerializer(system, payloads), ImmutableHashSet.CreateRange(payloads))))
            .WithStepWorkflow(definition) |> ignore) |> ignore
    use host = builder.Build()
    do! host.StartAsync(ct)
    Assert.Equal(typeof<ConfirmPayment>, (nonNull (definition.FindRegisteredEffect<ConfirmPayment>())).EffectType)
    Assert.Null(definition.FindRegisteredEffect<Confirming>())
    let run = definition.Ref(host.Services.GetRequiredService<ActorSystem>(), WorkflowId "payment")
    let initial = WaitingForPayment { Payment = "payment" }
    let paid = PaymentReceived { Receipt = "receipt" }
    let! _ = run.Start(initial, ct)
    let! status = run.GetStatusAsync(ct)
    Assert.Equal(initial, status.Step)
    let! reminders = store.GetRemindersForEntityAsync(ReminderEntity(definition.Name.Value, "payment"), ct = ct)
    Assert.Single(reminders) |> ignore
    let! delivery = run.Signal(paid, "delivery", ct)
    Assert.Equal(WorkflowSignalStatus.Accepted, delivery)
    let! outcome = run.WaitForOutcome(ct)
    Assert.Equal(PaymentFinished { Confirmation = "receipt" }, outcome)
    let confirming = ConfirmingPayment { Receipt = "receipt" }
    StepScenario.For(definition).Given(initial).WhenSignal(paid).ThenMovedTo(confirming) |> ignore
    StepScenario.For(definition).Given(confirming).WhenAnswer(ConfirmationReceived { Confirmation = "receipt" })
        .ThenFinishedWith(outcome) |> ignore
    do! host.StopAsync(ct)
}

type EmptyCase = | Empty | Filled of Waiting
type MultiFieldCase = | TooMany of Waiting * Paid
type ScalarCase = | Scalar of string
type RepeatedCase = | First of Waiting | Second of Waiting

[<Theory>]
[<InlineData("empty case", "Step workflow union case Empty must carry one record.")>]
[<InlineData("multi-field case", "Step workflow union case TooMany must carry one record.")>]
[<InlineData("scalar case", "Step workflow union case Scalar must carry one record.")>]
[<InlineData("repeated record", "Each step workflow union case must carry a different record type.")>]
let ``the core constructor rejects invalid FSharp union protocols`` testCase message =
    let error = Assert.Throws<ArgumentException>(fun () ->
        let name = WorkflowName "invalid-fsharp-payment"
        match testCase with
        | "empty case" -> StepWorkflow<EmptyCase, NoMessage, NoMessage, Outcome>(name, steps = id) |> ignore
        | "multi-field case" -> StepWorkflow<MultiFieldCase, NoMessage, NoMessage, Outcome>(name, steps = id) |> ignore
        | "scalar case" -> StepWorkflow<ScalarCase, NoMessage, NoMessage, Outcome>(name, steps = id) |> ignore
        | "repeated record" -> StepWorkflow<RepeatedCase, NoMessage, NoMessage, Outcome>(name, steps = id) |> ignore
        | _ -> invalidArg "testCase" "Unknown test case.")
    Assert.Equal("protocol", error.ParamName)
    Assert.Contains(message, error.Message)

type StopNotified = { Id: string }
type StopUnavailable = { RunId: string }
type EntityOutcome = Notified of StopNotified | Unavailable of StopUnavailable

[<Fact>]
let ``signal acknowledgements accept FSharp entity outcome cases without backticks`` () =
    let entity =
        EntityDefinition<int, string, int, EntityOutcome>(
            EntityTypeName "fsharp-signal", (fun _ -> 0),
            (fun _ id ctx -> ctx.Then(definition.Of(WorkflowId id).Signal(
                PaymentReceived { Receipt = id }, delivered = { Id = id }, notDelivered = { RunId = id },
                whenNotStarted = SignalWhenNotStarted.Acknowledge))),
            (fun _ outcome ctx ->
                match outcome with
                | Notified _ -> ctx.Persist 1
                | Unavailable _ -> ctx.Persist 2),
            (fun state next -> state + next))
    let scenario = DeciderScenario.For(entity)
    let work = scenario.When("payment").Work |> Seq.exactlyOne
    let signal = Assert.IsType<StoredSignal>(work.Inspect())
    Assert.Equal({ Id = "payment" }, Assert.IsType<StopNotified>(signal.Delivered))
    Assert.Equal({ RunId = "payment" }, Assert.IsType<StopUnavailable>(signal.NotDelivered))
    scenario.WhenAnswered(work, WorkflowSignalStatus.Accepted).ThenPersisted(1) |> ignore
    scenario.WhenAnswered(work, WorkflowSignalStatus.NotStarted).ThenPersisted(2) |> ignore
