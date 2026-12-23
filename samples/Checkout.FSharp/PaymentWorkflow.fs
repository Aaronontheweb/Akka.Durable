module Checkout.PaymentWorkflow

open System
open System.Threading
open System.Threading.Tasks
open Akka.Durable

type IPaymentGateway =
    abstract Confirm:
        receipt: string * idempotencyKey: string * ct: CancellationToken -> Task<string>

let definition =
    StepWorkflow<PaymentStep, PaymentSignal, PaymentAnswer, PaymentOutcome>(
        WorkflowName "payment",
        steps = (fun steps ->
            steps
                // Wait up to an hour for a payment. If the wait ends first, the run expires.
                .Step<WaitingForPayment>(
                    wait = (fun _ -> TimeSpan.FromHours 1.),
                    on = (fun on ->
                        on.Signal<PaymentReceived>(fun step paid ctx ->
                            ctx.Go(
                                ConfirmingPayment
                                    { OrderId = step.OrderId; Receipt = paid.Receipt }))
                          .Wake(fun step ctx ->
                            ctx.Finish(PaymentExpired { OrderId = step.OrderId }))))
                // Ask the gateway to confirm the receipt, then finish with its answer.
                .Step<ConfirmingPayment>(
                    enter = (fun step ->
                        Work.Issue({ Receipt = step.Receipt }: ConfirmWithGateway)),
                    on = (fun on ->
                        on.Answer<GatewayConfirmed>(fun _ confirmed ctx ->
                            ctx.Finish(PaymentSettled { Confirmation = confirmed.Confirmation }))
                          .Answer<GatewayUnavailable>(fun _ unavailable ctx ->
                            ctx.Finish(PaymentFailed { Reason = unavailable.Reason }))
                          // A repeated callback while confirming changes nothing.
                          .Ignore<PaymentReceived>()))),
        effects = (fun effects ->
            // The delivery ID stays the same on every retry, so the gateway can spot repeats.
            effects.Effect(
                (fun (context: EffectContext) (gateway: IPaymentGateway)
                     (effect: ConfirmWithGateway) ->
                    gateway.Confirm(effect.Receipt, context.Delivery.Id, context.Token)),
                answer = (fun _ confirmation -> GatewayConfirmed { Confirmation = confirmation }),
                // OutcomeUnknown means the gateway may have confirmed.
                // Keep the reason so someone can check.
                gaveUp = (fun _ failure -> GatewayUnavailable { Reason = failure.Reason }),
                retry =
                    Retry.Backoff(
                        TimeSpan.FromSeconds 1., TimeSpan.FromMinutes 1., attempts = 10))))
