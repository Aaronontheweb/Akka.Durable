using Akka.Durable;

namespace Checkout;

public interface IPaymentGateway
{
    Task<string> Confirm(string receipt, string idempotencyKey, CancellationToken ct);
}

public static class PaymentWorkflow
{
    public static readonly StepWorkflow<PaymentStep, PaymentSignal, PaymentAnswer, PaymentOutcome>
        Definition = new(new WorkflowName("payment"),
            steps: steps => steps
                // Wait up to an hour for a payment. If the wait ends first, the run expires.
                .Step<WaitingForPayment>(
                    wait: _ => TimeSpan.FromHours(1),
                    on: on => on
                        .Signal<PaymentReceived>((step, paid, ctx) =>
                            ctx.Go(new ConfirmingPayment(step.OrderId, paid.Receipt)))
                        .Wake((step, ctx) =>
                            ctx.Finish(new PaymentExpired(step.OrderId))))
                // Ask the gateway to confirm the receipt, then finish with its answer.
                .Step<ConfirmingPayment>(
                    enter: step => Work.Issue(new ConfirmWithGateway(step.Receipt)),
                    on: on => on
                        .Answer<GatewayConfirmed>((_, confirmed, ctx) =>
                            ctx.Finish(new PaymentSettled(confirmed.Confirmation)))
                        .Answer<GatewayUnavailable>((_, unavailable, ctx) =>
                            ctx.Finish(new PaymentFailed(unavailable.Reason)))
                        // A repeated callback while confirming changes nothing.
                        .Ignore<PaymentReceived>()),
            effects: effects => effects
                // The delivery ID stays the same on every retry, so the gateway can spot repeats.
                .Effect(
                    (EffectContext context, IPaymentGateway gateway, ConfirmWithGateway effect) =>
                        gateway.Confirm(effect.Receipt, context.Delivery.Id, context.Token),
                    answer: (_, confirmation) => new GatewayConfirmed(confirmation),
                    // OutcomeUnknown means the gateway may have confirmed.
                    // Keep the reason so someone can check.
                    gaveUp: (_, failure) => new GatewayUnavailable(failure.Reason),
                    retry: Retry.Backoff(
                        TimeSpan.FromSeconds(1), TimeSpan.FromMinutes(1), attempts: 10)));
}
