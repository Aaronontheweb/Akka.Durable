using Akka.Actor;
using Akka.Serialization;
using Akka.Serialization.V2;

// Its own namespace, like the checkout's: names such as Waiting and Paid are too general to share.
namespace Akka.Durable.Tests.Fixtures.Campaigns;

public interface ICampaignProtocol;

// Input
/// <param name="Id">The invoice.</param>
/// <param name="DueAt">When the invoice is due: the first reminder goes out then.</param>
/// <param name="Pause">How long to wait between reminders.</param>
/// <param name="Grace">
/// How long collections gives the customer before it takes over, and how long a payment the customer says they
/// made has to show up.
/// </param>
/// <param name="Reminders">How many reminders to send before collections.</param>
[AkkaSerializable(Manifest = "campaign-invoice-v1")]
public sealed record Invoice(
    [property: AkkaField(0)] string Id,
    [property: AkkaField(1)] DateTimeOffset DueAt,
    [property: AkkaField(2)] TimeSpan Pause,
    [property: AkkaField(3)] TimeSpan Grace,
    [property: AkkaField(4)] int Reminders) : ICampaignProtocol;

// Signals
[AkkaSerializable(Manifest = "campaign-send-now-v1", AllowEmpty = true)]
public sealed record SendNow : ICampaignProtocol;

[AkkaSerializable(Manifest = "campaign-paid-v1", AllowEmpty = true)]
public sealed record Paid : ICampaignProtocol;

[AkkaSerializable(Manifest = "campaign-stop-requested-v1")]
public sealed record StopRequested(
    [property: AkkaField(0)] string Reason,
    [property: AkkaField(1)] string By) : ICampaignProtocol;

[AkkaSerializable(Manifest = "campaign-fact-v1")]
public readonly union CampaignFact(SendNow, Paid, StopRequested) : ICampaignProtocol;

// Outcomes
[AkkaSerializable(Manifest = "campaign-paid-in-full-v1", AllowEmpty = true)]
public sealed record PaidInFull : ICampaignProtocol;

[AkkaSerializable(Manifest = "campaign-sent-to-collections-v1", AllowEmpty = true)]
public sealed record SentToCollections : ICampaignProtocol;

[AkkaSerializable(Manifest = "campaign-stopped-v1")]
public sealed record CampaignStopped([property: AkkaField(0)] string Reason) : ICampaignProtocol;

[AkkaSerializable(Manifest = "campaign-outcome-v1")]
public readonly union CampaignOutcome(PaidInFull, SentToCollections, CampaignStopped) : ICampaignProtocol;

[AkkaSerializer<ICampaignProtocol>("campaign-test", 22603)]
public sealed partial class CampaignSerializer : AkkaSerializer;

/// <summary>The campaign slice used by entity delivery tests. Only a payment, a stop or the deadline ends it.</summary>
public static class CampaignDelivery
{
    public static readonly StepWorkflow<Invoice, CampaignFact, NoMessage, CampaignOutcome> Definition = Define("campaigns");
    internal static readonly StepWorkflow<Invoice, CampaignFact, NoMessage, CampaignOutcome> BehindTransport =
        Define("controlled-campaigns");

    private static StepWorkflow<Invoice, CampaignFact, NoMessage, CampaignOutcome> Define(string name) =>
        new(new WorkflowName(name), steps => steps.Step<Invoice>(wakeAt: invoice => invoice.DueAt,
            on: on => on.Signal<Paid>((_, _, ctx) => ctx.Finish(new PaidInFull()))
                .Signal<StopRequested>((_, stop, ctx) => ctx.Finish(new CampaignStopped(stop.Reason)))
                .Signal<SendNow>((invoice, _, ctx) => ctx.Stay(invoice with { Reminders = invoice.Reminders - 1 }))
                .Wake((_, ctx) => ctx.Finish(new SentToCollections()))));
}
