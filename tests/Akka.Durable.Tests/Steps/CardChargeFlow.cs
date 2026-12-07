using Akka.Durable.Steps;
using Akka.Serialization.V2;
using Step = Akka.Durable.Steps.Step<Akka.Durable.Tests.Steps.ChargeData, string>;

namespace Akka.Durable.Tests.Steps;

public static class CardChargeFlow
{
    public static readonly StepFlow<string, string> Definition =
        Flow.Define("step-card-charge", start: (string invoice) => Go.To(Charge, new ChargeData(invoice)))
            .Signals<CardSignal>()
            .InEveryStep(on => on
                .On<ChargeSucceeded>((_, _) => Go.Finish("paid"))
                .On<ChargeDeclined>((d, signal, ctx) => Go.To(Report, d.Record(signal, ctx.Now)))
                .On<CancelCharge>((_, _) => Go.Finish("cancelled"))
                .Ignore<PayNow>())
            .IgnoreWhen<ChargeSucceeded>((d, signal) => d.Attempt != signal.Attempt)
            .IgnoreWhen<ChargeDeclined>((d, signal) => d.Attempt != signal.Attempt);

    internal static Step Charge() => Step
        .Call((ICardChargeService service, ChargeData d) => service.Charge(d.Invoice, d.Attempt, Durable.Delivery, Durable.Token),
            Retry.Once, gaveUp: (_, _, _) => Go.Finish("unavailable"))
        .Then(d => Go.Stay(d));

    internal static Step Report() => Step
        .Call((ICardChargeService service, ChargeData d) => service.Report(d.Invoice, d.Reason!, Durable.Token))
        .Then(AfterReport)
        .On<ChargeDeclined>((d, signal) => Go.Stay(d with { Held = signal }))
        .On<ChargeSucceeded>((d, _) => d.Attempt == 3 ? Go.Stay(d with { Paid = true }) : Go.Finish("paid"));

    internal static Step WaitToRetry() => Step
        .WaitUntil(d => d.RetryAt)
        .Then(d => Go.To(Charge, d.NextAttempt()))
        .On<PayNow>((d, _) => Go.To(Charge, d.NextAttempt()));

    private static Transition<ChargeData, string> AfterReport(ChargeData d, StepContext ctx)
    {
        if (d.Paid) return Go.Finish("paid");
        if (d.Held is { } held) return Go.To(Report, d.Record(held, ctx.Now));
        return d.Attempt == 3 ? Go.Finish("declined") : Go.To(WaitToRetry, d);
    }
}

[AkkaSerializable(Manifest = "step-test-card-data")]
public sealed record ChargeData(
    [property: AkkaField(0)] string Invoice,
    [property: AkkaField(1)] int Attempt = 1,
    [property: AkkaField(2)] string? Reason = null,
    [property: AkkaField(3)] DateTimeOffset RetryAt = default,
    [property: AkkaField(4)] ChargeDeclined? Held = null,
    [property: AkkaField(5)] bool Paid = false)
{
    internal ChargeData Record(ChargeDeclined signal, DateTimeOffset now) => this with
    {
        Reason = signal.Reason, Held = null,
        RetryAt = now.AddHours(Attempt == 1 ? 1 : 24),
    };

    internal ChargeData NextAttempt() => new(Invoice, Attempt + 1);
}

[AkkaSerializable(Manifest = "step-test-card-succeeded")]
public sealed record ChargeSucceeded([property: AkkaField(0)] int Attempt);

[AkkaSerializable(Manifest = "step-test-card-declined")]
public sealed record ChargeDeclined([property: AkkaField(0)] int Attempt, [property: AkkaField(1)] string Reason);

[AkkaSerializable(Manifest = "step-test-card-cancel", AllowEmpty = true)]
public sealed record CancelCharge;

[AkkaSerializable(Manifest = "step-test-card-pay-now", AllowEmpty = true)]
public sealed record PayNow;

public readonly union CardSignal(ChargeSucceeded, ChargeDeclined, CancelCharge, PayNow);

public interface ICardChargeService
{
    Task Charge(string invoice, int attempt, WorkDelivery delivery, CancellationToken ct);
    Task Report(string invoice, string reason, CancellationToken ct);
}
