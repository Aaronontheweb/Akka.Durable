using Akka.Durable;
using Akka.Serialization.V2;

namespace Checkout;

// Manifests and AkkaField numbers are the stored format. Never reuse or renumber them.

// Steps: the run waits for a payment, then confirms it with the gateway.
[AkkaSerializable(Manifest = "waiting-for-payment-v1")]
public sealed record WaitingForPayment(
    [property: AkkaField(0)] string OrderId) : ICheckoutPayload;

[AkkaSerializable(Manifest = "confirming-payment-v1")]
public sealed record ConfirmingPayment(
    [property: AkkaField(0)] string OrderId,
    [property: AkkaField(1)] string Receipt) : ICheckoutPayload;

// Signal: the customer paid.
[AkkaSerializable(Manifest = "payment-received-v1")]
public sealed record PaymentReceived(
    [property: AkkaField(0)] string Receipt) : ICheckoutPayload;

// Work and its answers: ask the gateway to confirm the receipt.
[AkkaSerializable(Manifest = "confirm-with-gateway-v1")]
public sealed record ConfirmWithGateway(
    [property: AkkaField(0)] string Receipt) : ICheckoutPayload;

[AkkaSerializable(Manifest = "gateway-confirmed-v1")]
public sealed record GatewayConfirmed(
    [property: AkkaField(0)] string Confirmation) : ICheckoutPayload;

[AkkaSerializable(Manifest = "gateway-unavailable-v1")]
public sealed record GatewayUnavailable(
    [property: AkkaField(0)] WorkGiveUpReason Reason) : ICheckoutPayload;

// Outcomes: how the run ends.
[AkkaSerializable(Manifest = "payment-settled-v1")]
public sealed record PaymentSettled(
    [property: AkkaField(0)] string Confirmation) : ICheckoutPayload;

[AkkaSerializable(Manifest = "payment-expired-v1")]
public sealed record PaymentExpired(
    [property: AkkaField(0)] string OrderId) : ICheckoutPayload;

[AkkaSerializable(Manifest = "payment-failed-v1")]
public sealed record PaymentFailed(
    [property: AkkaField(0)] WorkGiveUpReason Reason) : ICheckoutPayload;

// A step workflow names four unions: its steps, the signals it accepts,
// the answers to its work, and the ways it can finish.
public readonly union PaymentStep(WaitingForPayment, ConfirmingPayment);
public readonly union PaymentSignal(PaymentReceived);
public readonly union PaymentAnswer(GatewayConfirmed, GatewayUnavailable);
public readonly union PaymentOutcome(PaymentSettled, PaymentExpired, PaymentFailed);
