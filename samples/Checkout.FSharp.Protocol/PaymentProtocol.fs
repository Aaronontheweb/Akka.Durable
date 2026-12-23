namespace Checkout

open Akka.Durable
open Akka.Serialization.V2

/// Every serialized type implements ICheckoutPayload, so one generated serializer covers them all.
type ICheckoutPayload = interface end

// Manifests and AkkaField numbers are the stored format. Never reuse or renumber them.

// Steps: the run waits for a payment, then confirms it with the gateway.
[<AkkaSerializable(Manifest = "waiting-for-payment-v1")>]
type WaitingForPayment =
    { [<AkkaField(0)>] OrderId: string }
    interface ICheckoutPayload

[<AkkaSerializable(Manifest = "confirming-payment-v1")>]
type ConfirmingPayment =
    { [<AkkaField(0)>] OrderId: string
      [<AkkaField(1)>] Receipt: string }
    interface ICheckoutPayload

// Signal: the customer paid.
[<AkkaSerializable(Manifest = "payment-received-v1")>]
type PaymentReceived =
    { [<AkkaField(0)>] Receipt: string }
    interface ICheckoutPayload

// Work and its answers: ask the gateway to confirm the receipt.
[<AkkaSerializable(Manifest = "confirm-with-gateway-v1")>]
type ConfirmWithGateway =
    { [<AkkaField(0)>] Receipt: string }
    interface ICheckoutPayload

[<AkkaSerializable(Manifest = "gateway-confirmed-v1")>]
type GatewayConfirmed =
    { [<AkkaField(0)>] Confirmation: string }
    interface ICheckoutPayload

[<AkkaSerializable(Manifest = "gateway-unavailable-v1")>]
type GatewayUnavailable =
    { [<AkkaField(0)>] Reason: WorkGiveUpReason }
    interface ICheckoutPayload

// Outcomes: how the run ends.
[<AkkaSerializable(Manifest = "payment-settled-v1")>]
type PaymentSettled =
    { [<AkkaField(0)>] Confirmation: string }
    interface ICheckoutPayload

[<AkkaSerializable(Manifest = "payment-expired-v1")>]
type PaymentExpired =
    { [<AkkaField(0)>] OrderId: string }
    interface ICheckoutPayload

[<AkkaSerializable(Manifest = "payment-failed-v1")>]
type PaymentFailed =
    { [<AkkaField(0)>] Reason: WorkGiveUpReason }
    interface ICheckoutPayload

// A step workflow names four unions: its steps, the signals it accepts,
// the answers to its work, and the ways it can finish.
// Each case carries the record of the same name.
type PaymentStep =
    | WaitingForPayment of WaitingForPayment
    | ConfirmingPayment of ConfirmingPayment

type PaymentSignal = PaymentReceived of PaymentReceived

type PaymentAnswer =
    | GatewayConfirmed of GatewayConfirmed
    | GatewayUnavailable of GatewayUnavailable

type PaymentOutcome =
    | PaymentSettled of PaymentSettled
    | PaymentExpired of PaymentExpired
    | PaymentFailed of PaymentFailed
