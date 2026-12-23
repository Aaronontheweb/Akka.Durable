module Checkout.Order

open Akka.Durable

type private OrderContext = DecisionContext<OrderState, OrderCommand, OrderEvent>

let private decide state command (ctx: OrderContext) =
    match state, command with
    | New, PlaceOrder order ->
        ctx.Persist(OrderPlaced order.Total)
            .Then(Work.Issue({ OrderId = ctx.EntityId.Value }: StartPayment))
            .Reply(order, Placed order.Total)

    // Placing the same order again changes nothing: reply with where it stands.
    | _, PlaceOrder order -> ctx.Reply(order, state)

    // Pass the receipt to the payment run. If the run has not started, the signal waits.
    | Placed _, ReceivePayment payment ->
        let run = PaymentWorkflow.definition.Of(WorkflowId ctx.EntityId.Value)
        ctx.Then(run.Signal(PaymentReceived { Receipt = payment.Receipt }))

    // Too early or too late. A real shop refunds a late payment; this sample does not.
    | _, ReceivePayment _ -> ctx.Ignore()

let private onOutcome _ outcome (ctx: OrderContext) =
    match outcome with
    | PaymentSettled settled -> ctx.Persist(OrderPaid settled.Confirmation)
    | PaymentExpired _ -> ctx.Persist OrderExpired
    | PaymentFailed failed -> ctx.Persist(OrderFailed failed.Reason)

let private evolve _ event =
    match event with
    | OrderPlaced total -> Placed total
    | OrderPaid confirmation -> Paid confirmation
    | OrderExpired -> Expired
    | OrderFailed reason -> Failed reason

let definition =
    EntityDefinition<OrderState, OrderCommand, OrderEvent, PaymentOutcome>(
        EntityTypeName "order", (fun _ -> New), decide, onOutcome, evolve,
        effects = (fun effects ->
            // Start a payment run named after the order. The run's outcome goes to onOutcome.
            effects.WorkflowEffect(fun (start: StartPayment) ->
                PaymentWorkflow.definition.StartWithOutcome(
                    WorkflowId start.OrderId, WaitingForPayment { OrderId = start.OrderId }))))
