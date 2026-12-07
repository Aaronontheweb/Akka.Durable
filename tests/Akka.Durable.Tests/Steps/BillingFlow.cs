using Akka.Durable.Steps;
using Akka.Serialization.V2;
using Step = Akka.Durable.Steps.Step<Akka.Durable.Tests.Steps.BillingData, string>;

namespace Akka.Durable.Tests.Steps;

public static class BillingFlow
{
    public static readonly StepFlow<string, string> Definition =
        Flow.Define("step-billing", start: (string invoice) => Go.To(Reserve, new BillingData(invoice)));

    internal static Step Reserve() => Step
        .Call((IBillingService service, BillingData d) => service.Reserve(d.Invoice, Durable.Token))
        .Then((d, number) => Go.To(Announce, d with { Number = number }));

    internal static Step Announce() => Step
        .Call((IBillingService service, BillingData d) => service.Announce(d.Invoice, d.Number, Durable.Token))
        .Then(d => Go.To(Create, d));

    internal static Step Create() => Step
        .Call((IBillingService service, BillingData d) => service.Create(d.Invoice, d.Number, Durable.Token))
        .Then((d, answer) => answer == "refused"
            ? Go.To(Alert, d with { Result = answer })
            : Go.To(Report, d with { Result = answer }));

    internal static Step Alert() => Step
        .Call((IBillingService service, BillingData d) => service.Alert(d.Invoice, d.Result, Durable.Token),
            Retry.Once, gaveUp: d => Go.To(Report, d))
        .Then(d => Go.To(Report, d));

    [Durable("report-invoice")]
    internal static Step Report() => Step
        .Call((IBillingService service, BillingData d) => service.Report(new BillingReport(d.Invoice, d.Result), Durable.Token))
        .Then(d => Go.Finish(d.Result));
}

[AkkaSerializable(Manifest = "step-test-billing-data")]
public sealed record BillingData(
    [property: AkkaField(0)] string Invoice,
    [property: AkkaField(1)] int Number = 0,
    [property: AkkaField(2)] string Result = "");

[AkkaSerializable(Manifest = "step-test-billing-report")]
public sealed record BillingReport(
    [property: AkkaField(0)] string Invoice,
    [property: AkkaField(1)] string Result);

public interface IBillingService
{
    Task<int> Reserve(string invoice, CancellationToken ct);
    Task Announce(string invoice, int number, CancellationToken ct);
    Task<string> Create(string invoice, int number, CancellationToken ct);
    Task Alert(string invoice, string reason, CancellationToken ct);
    Task Report(BillingReport report, CancellationToken ct);
}
