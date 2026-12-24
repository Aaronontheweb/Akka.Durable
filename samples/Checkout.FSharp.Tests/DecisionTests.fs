// Decision tests run the definitions as plain functions: no actor system, journal or clock.
module Checkout.Tests.DecisionTests

open Akka.Durable
open Akka.Durable.TestKit
open Checkout
open Xunit

let waiting = WaitingForPayment { OrderId = "order-42" }
let confirming = ConfirmingPayment { OrderId = "order-42"; Receipt = "receipt-7" }

[<Fact>]
let ``a payment moves the run to confirmation`` () =
    StepScenario.For(PaymentWorkflow.definition)
        .Given(waiting)
        .WhenSignal(PaymentReceived { Receipt = "receipt-7" })
        .ThenMovedTo(confirming)
        .ThenIssued({ Receipt = "receipt-7" }: ConfirmWithGateway)
    |> ignore

[<Fact>]
let ``a confirmed payment settles`` () =
    StepScenario.For(PaymentWorkflow.definition)
        .Given(confirming)
        .WhenAnswer(GatewayConfirmed { Confirmation = "confirmed-7" })
        .ThenFinishedWith(PaymentSettled { Confirmation = "confirmed-7" })
    |> ignore

[<Fact>]
let ``an unavailable gateway fails the payment`` () =
    StepScenario.For(PaymentWorkflow.definition)
        .Given(confirming)
        .WhenAnswer(GatewayUnavailable { Reason = WorkGiveUpReason.RetriesExhausted })
        .ThenFinishedWith(PaymentFailed { Reason = WorkGiveUpReason.RetriesExhausted })
    |> ignore

[<Fact>]
let ``an unpaid run expires when its wait ends`` () =
    StepScenario.For(PaymentWorkflow.definition)
        .Given(waiting)
        .WhenWake()
        .ThenFinishedWith(PaymentExpired { OrderId = "order-42" })
    |> ignore

[<Fact>]
let ``a repeated payment while confirming is ignored`` () =
    StepScenario.For(PaymentWorkflow.definition)
        .Given(confirming)
        .WhenSignal(PaymentReceived { Receipt = "receipt-7" })
        .ThenIgnored()
    |> ignore

// .Issue and .Signal check the work a decision issued.
// The hosted tests check that the payment run is named after the order.
[<Fact>]
let ``placing an order issues a payment for it`` () =
    let place = { Total = 99.95m }

    DeciderScenario.For(Order.definition).ForEntity(EntityId "order-42")
        .When(PlaceOrder place)
        .ThenPersisted(OrderPlaced 99.95m)
        .ThenReplied(place, Placed 99.95m)
        .Issue({ OrderId = "order-42" }: StartPayment)
    |> ignore

[<Fact>]
let ``placing an order twice does not start a second payment`` () =
    let place = { Total = 99.95m }

    DeciderScenario.For(Order.definition)
        .Given(OrderPlaced 99.95m)
        .When(PlaceOrder place)
        .ThenNothingPersisted()
        .ThenNoWork()
        .ThenReplied(place, Placed 99.95m)
    |> ignore

[<Fact>]
let ``the order passes a payment to its run`` () =
    DeciderScenario.For(Order.definition).ForEntity(EntityId "order-42")
        .Given(OrderPlaced 99.95m)
        .When(ReceivePayment { Receipt = "receipt-7" })
        .ThenNothingPersisted()
        .Signal(
            PaymentWorkflow.definition.Of(WorkflowId "order-42"),
            PaymentReceived { Receipt = "receipt-7" })
    |> ignore

[<Fact>]
let ``the order records how the payment ended`` () =
    let scenario = DeciderScenario.For(Order.definition)
    let startPayment = scenario.When(PlaceOrder { Total = 99.95m }).SingleEffect<StartPayment>()
    let placed = scenario.Given(OrderPlaced 99.95m)

    placed.WhenAnswered(startPayment, PaymentSettled { Confirmation = "confirmed-7" })
        .ThenPersisted(OrderPaid "confirmed-7")
    |> ignore

    placed.WhenAnswered(startPayment, PaymentExpired { OrderId = "order-42" })
        .ThenPersisted(OrderExpired)
    |> ignore

    placed.WhenAnswered(startPayment, PaymentFailed { Reason = WorkGiveUpReason.RetriesExhausted })
        .ThenPersisted(OrderFailed WorkGiveUpReason.RetriesExhausted)
    |> ignore
