module Akka.Durable.FSharp.Tests.Protocol.PaymentProtocol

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
