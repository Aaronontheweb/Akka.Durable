module Akka.Durable.FSharp.Tests.StepWorkflowSpecs

open System
open System.IO
open System.Threading
open System.Threading.Tasks
open Akka.Actor
open Akka.Durable
open Akka.Durable.FSharp.Tests.Protocol.PaymentProtocol
open Akka.Durable.FSharp.Tests.Serialization
open Akka.Durable.TestKit
open Akka.Hosting
open Akka.Persistence.Hosting
open Akka.Persistence.Sql.Hosting
open LinqToDB
open Akka.Reminders
open Akka.Reminders.Storage
open Akka.Serialization
open Microsoft.Extensions.Hosting
open Microsoft.Extensions.DependencyInjection
open Xunit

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
                (fun (context: EffectContext) (receipts: Receipts) (effect: ConfirmPayment) -> receipts.Confirm(effect.Receipt)),
                answer = (fun _ confirmation -> ConfirmationReceived { Confirmation = confirmation }))))

[<Fact>]
let ``a hosted FSharp constructor workflow stores a wait and finishes after a signal and work answer`` () = task {
    use bound = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken)
    bound.CancelAfter(TimeSpan.FromSeconds 15.)
    let ct = bound.Token
    let builder = Host.CreateApplicationBuilder()
    let store = InMemoryReminderStorage()
    builder.Services.AddSingleton<Receipts>() |> ignore
    builder.Services.AddAkka("fsharp-steps", fun akka ->
        akka.WithInMemoryJournal()
            .WithDurableEntityReminders(fun reminders -> reminders.WithStorage(store) |> ignore)
            .AddHocon("akka.actor.serialize-messages = on", HoconAddMode.Prepend)
            .WithCustomSerializer(Func<ExtendedActorSystem, SerializerDetails>(PaymentSerializer.CreateSerializerDetails))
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

[<Fact>]
let ``a new FSharp host recovers the step and the finished outcome from SQLite`` () = task {
    use bound = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken)
    bound.CancelAfter(TimeSpan.FromSeconds 15.)
    let ct = bound.Token
    let directory = Directory.CreateTempSubdirectory("durable-fsharp-steps-")
    let journal = Path.Combine(directory.FullName, "journal.db")
    let createHost () =
        let builder = Host.CreateApplicationBuilder()
        builder.Services.AddSingleton<Receipts>() |> ignore
        builder.Services.AddAkka("fsharp-step-recovery", fun akka ->
            akka.WithSqlPersistence(connectionString = $"Data Source={journal}", providerName = ProviderName.SQLiteMS)
                .WithDurableEntityReminders()
                .WithCustomSerializer(Func<ExtendedActorSystem, SerializerDetails>(PaymentSerializer.CreateSerializerDetails))
                .WithStepWorkflow(definition) |> ignore) |> ignore
        builder.Build()
    let getRun (host: IHost) =
        definition.Ref(host.Services.GetRequiredService<ActorSystem>(), WorkflowId "recover-payment")
    let initial = WaitingForPayment { Payment = "payment" }
    let signal = PaymentReceived { Receipt = "receipt" }
    try
        do! task {
            use host = createHost ()
            do! host.StartAsync(ct)
            let! _ = (getRun host).Start(initial, ct)
            do! host.StopAsync(ct)
        }
        do! task {
            use host = createHost ()
            do! host.StartAsync(ct)
            let run = getRun host
            let! status = run.GetStatusAsync(ct)
            Assert.Equal(initial, status.Step)
            let! delivery = run.Signal(signal, "payment-1", ct)
            Assert.Equal(WorkflowSignalStatus.Accepted, delivery)
            let! outcome = run.WaitForOutcome(ct)
            Assert.Equal(PaymentFinished { Confirmation = "receipt" }, outcome)
            do! host.StopAsync(ct)
        }
        use host = createHost ()
        do! host.StartAsync(ct)
        let run = getRun host
        let! outcome = run.WaitForOutcome(ct)
        Assert.Equal(PaymentFinished { Confirmation = "receipt" }, outcome)
        let! delivery = run.Signal(signal, "payment-1", ct)
        Assert.Equal(WorkflowSignalStatus.Duplicate, delivery)
        let! closed = run.Signal(signal, "payment-2", ct)
        Assert.Equal(WorkflowSignalStatus.Closed, closed)
        do! host.StopAsync(ct)
    finally
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools()
        directory.Delete(recursive = true)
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

let unionCaseDefinition =
    StepWorkflow<Step, Signal, Answer, Outcome>(
        WorkflowName "fsharp-payment-cases",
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
                          .Signal<Paid>(fun _ paid ctx -> ctx.Stay(ConfirmingPayment { Receipt = paid.Receipt }))))),
        effects = (fun effects ->
            effects.Effect(
                (fun (_: EffectContext) (receipts: Receipts) (effect: ConfirmPayment) -> receipts.Confirm(effect.Receipt)),
                answer = (fun _ confirmation -> ConfirmationReceived { Confirmation = confirmation }))))

[<Fact>]
let ``step decisions accept FSharp union cases`` () =
    let waiting = WaitingForPayment { Payment = "payment" }
    let confirming = ConfirmingPayment { Receipt = "receipt" }
    let scenario = StepScenario.For(unionCaseDefinition)
    scenario.Given(waiting).WhenSignal(PaymentReceived { Receipt = "receipt" })
        .ThenMovedTo(confirming).ThenIssued({ Receipt = "receipt" }: ConfirmPayment) |> ignore
    scenario.Given(confirming).WhenSignal(PaymentReceived { Receipt = "second" })
        .ThenStayedWith(ConfirmingPayment { Receipt = "second" }) |> ignore
    scenario.Given(confirming).WhenAnswer(ConfirmationReceived { Confirmation = "confirmed" })
        .ThenFinishedWith(PaymentFinished { Confirmation = "confirmed" }) |> ignore
    scenario.Given(waiting).WhenWake()
        .ThenFinishedWith(PaymentFinished { Confirmation = "payment" }) |> ignore

[<Fact>]
let ``a case of the wrong union fails the decision`` () =
    let wrong =
        StepWorkflow<Step, Signal, NoMessage, Outcome>(
            WorkflowName "fsharp-payment-wrong-case",
            steps = (fun steps ->
                steps.Step<Waiting>(on = (fun on ->
                    on.Signal<Paid>(fun _ _ ctx -> ctx.Go(PaymentFinished { Confirmation = "not a step" }))))
                    .Step<Confirming>(final = true)))
    let error = Assert.ThrowsAny<Exception>(fun () ->
        StepScenario.For(wrong).Given(WaitingForPayment { Payment = "payment" })
            .WhenSignal(PaymentReceived { Receipt = "receipt" }) |> ignore)
    Assert.Contains("PaymentResult", error.Message)

[<Akka.Serialization.V2.AkkaSerializable(Manifest = "fsharp-start-run-v1")>]
type StartRun = { RunId: string }

[<Fact>]
let ``a workflow effect without an answer passes the run's outcome to the entity`` () =
    let entity =
        EntityDefinition<int, string, int, Outcome>(
            EntityTypeName "fsharp-starter", (fun _ -> 0),
            (fun _ id ctx -> ctx.Then(Work.Issue { RunId = id })),
            (fun _ (PaymentFinished result) ctx -> ctx.Persist result.Confirmation.Length),
            (fun state next -> state + next),
            effects = (fun effects ->
                effects.WorkflowEffect(fun (start: StartRun) ->
                    definition.StartWithOutcome(WorkflowId start.RunId, WaitingForPayment { Payment = start.RunId }))))
    let scenario = DeciderScenario.For(entity)
    let work = scenario.When("run-1").SingleEffect<StartRun>()
    scenario.WhenAnswered(work, PaymentFinished { Confirmation = "abc" }).ThenPersisted(3) |> ignore
