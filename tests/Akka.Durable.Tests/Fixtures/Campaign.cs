// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using System.Collections.Concurrent;
using Akka.Actor;
using Akka.Serialization;
using Akka.Serialization.V2;
using Microsoft.Extensions.DependencyInjection;

// Its own namespace, like the checkout's: names such as Waiting and Paid are too general to share.
namespace Akka.Durable.Tests.Fixtures.Campaigns;

// A reminder campaign for an unpaid invoice. It waits until the invoice is due, sends reminders with a pause
// between them, and after the last one hands the invoice to collections and waits out a grace period. A payment
// ends it in any state. Each of the three kinds of state is here: a wait, work, and work with a wait.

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

// States
/// <summary>Waits for the due date: a timer given as a date.</summary>
[AkkaSerializable(Manifest = "campaign-due-date-reached-v1", AllowEmpty = true)]
public sealed record DueDateReached : ICampaignProtocol;

/// <summary>Someone asked for a reminder to go out now.</summary>
[AkkaSerializable(Manifest = "campaign-send-now-v1", AllowEmpty = true)]
public sealed record SendNow : ICampaignProtocol;

[AkkaSerializable(Manifest = "campaign-reminder-sent-v1", AllowEmpty = true)]
public sealed record ReminderSent : ICampaignProtocol;

[AkkaSerializable(Manifest = "campaign-pause-over-v1", AllowEmpty = true)]
public sealed record PauseOver : ICampaignProtocol;

[AkkaSerializable(Manifest = "campaign-collections-notified-v1", AllowEmpty = true)]
public sealed record CollectionsNotified : ICampaignProtocol;

/// <summary>Collections will not take the invoice yet. The campaign goes back to reminders.</summary>
[AkkaSerializable(Manifest = "campaign-collections-declined-v1", AllowEmpty = true)]
public sealed record CollectionsDeclined : ICampaignProtocol;

[AkkaSerializable(Manifest = "campaign-grace-over-v1", AllowEmpty = true)]
public sealed record GraceOver : ICampaignProtocol;

[AkkaSerializable(Manifest = "campaign-paid-v1", AllowEmpty = true)]
public sealed record Paid : ICampaignProtocol;

/// <summary>Someone asked to stop the campaign.</summary>
/// <param name="Reason">Why the campaign should stop.</param>
/// <param name="By">Who or what asked: an id, not a person's name.</param>
[AkkaSerializable(Manifest = "campaign-stop-requested-v1")]
public sealed record StopRequested(
    [property: AkkaField(0)] string Reason,
    [property: AkkaField(1)] string By) : ICampaignProtocol;

/// <summary>The customer says they paid.</summary>
[AkkaSerializable(Manifest = "campaign-payment-claimed-v1", AllowEmpty = true)]
public sealed record PaymentClaimed : ICampaignProtocol;

/// <summary>A check found no payment yet.</summary>
[AkkaSerializable(Manifest = "campaign-not-yet-paid-v1", AllowEmpty = true)]
public sealed record NotYetPaid : ICampaignProtocol;

/// <summary>The payment the customer claimed did not show up in time.</summary>
[AkkaSerializable(Manifest = "campaign-check-overdue-v1", AllowEmpty = true)]
public sealed record CheckOverdue : ICampaignProtocol;

/// <summary>A piece of work got no answer.</summary>
[AkkaSerializable(Manifest = "campaign-work-failed-v1")]
public sealed record WorkFailed(
    [property: AkkaField(0)] string What,
    [property: AkkaField(1)] WorkGiveUpReason Reason) : ICampaignProtocol;

[AkkaSerializable(Manifest = "campaign-fact-v1")]
public readonly union CampaignFact(
    DueDateReached, SendNow, ReminderSent, PauseOver, CollectionsNotified, CollectionsDeclined, GraceOver,
    Paid, StopRequested, PaymentClaimed, NotYetPaid, CheckOverdue, WorkFailed) : ICampaignProtocol;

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
public sealed partial class CampaignSerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}

/// <summary>The campaign slice used by entity delivery tests. Only a payment, a stop or the deadline ends it.</summary>
public sealed class CampaignDelivery : Workflow<Invoice, CampaignFact, CampaignOutcome>
{
    public static readonly WorkflowType<Invoice, CampaignFact, CampaignOutcome> Definition = Define<CampaignDelivery>("campaigns");
    internal static readonly WorkflowType<Invoice, CampaignFact, CampaignOutcome> BehindTransport =
        Define<CampaignDelivery>("controlled-campaigns");

    protected override async Durable<CampaignOutcome> Run(Invoice input, WorkflowContext<CampaignFact> ctx)
    {
        while (true)
        {
            CampaignOutcome? outcome = (await ctx.Wait(until: input.DueAt)) switch
            {
                WorkflowDeadline => (CampaignOutcome)new SentToCollections(),
                WorkflowSignal<CampaignFact> received => received.Signal switch
                {
                    Paid => (CampaignOutcome)new PaidInFull(),
                    StopRequested stop => (CampaignOutcome)new CampaignStopped(stop.Reason),
                    DueDateReached or SendNow or ReminderSent or PauseOver or CollectionsNotified or CollectionsDeclined or
                        GraceOver or PaymentClaimed or NotYetPaid or CheckOverdue or WorkFailed => (CampaignOutcome?)null,
                },
            };
            if (outcome is { } finished) return finished;
        }
    }
}
