namespace Checkout

open Akka.Durable
open Akka.Serialization.V2

// PlaceOrder replies with the state itself: the union already says where the order stands.
[<AkkaSerializable(Manifest = "order-state-v1")>]
type OrderState =
    | New
    | Placed of total: decimal
    | Paid of confirmation: string
    | Expired
    | Failed of reason: WorkGiveUpReason
    interface ICheckoutPayload

// Commands: place the order and hear back its state, or pass on the payment provider's callback.
// PlaceOrder's IReplies names OrderCommand, and OrderCommand names PlaceOrder,
// so they are declared together with `and`.
[<AkkaSerializable(Manifest = "order-command-v1")>]
type OrderCommand =
    | PlaceOrder of PlaceOrder
    | ReceivePayment of ReceivePayment
    interface ICheckoutPayload

// A case record is stored inside its union, so it needs no manifest of its own.
and [<AkkaSerializable>] PlaceOrder =
    { [<AkkaField(0)>] Total: decimal }
    interface IReplies<OrderCommand, OrderState>

and [<AkkaSerializable>] ReceivePayment =
    { [<AkkaField(0)>] Receipt: string }

// Events: what happened to the order.
[<AkkaSerializable(Manifest = "order-event-v1")>]
type OrderEvent =
    | OrderPlaced of total: decimal
    | OrderPaid of confirmation: string
    | OrderExpired
    | OrderFailed of reason: WorkGiveUpReason
    interface ICheckoutPayload

// Work: start the order's payment run and wait for its outcome.
[<AkkaSerializable(Manifest = "start-payment-v1")>]
type StartPayment =
    { [<AkkaField(0)>] OrderId: string }
    interface ICheckoutPayload
