using Akka.Actor;
using Akka.Durable.TestKit;
using Akka.Hosting;
using Akka.Reminders;
using Akka.Reminders.Storage;
using Akka.Serialization.V2;
using Xunit;

namespace Akka.Durable.CompileTests.Guide;

// Samples from the step workflow and testing pages.
public interface IPaymentPayload;

[AkkaSerializer<IPaymentPayload>("card-payment", 23001)]
public sealed partial class PaymentSerializer : AkkaSerializer;

public readonly union PaymentStep(Charging, WaitingToRetry);
public readonly union PaymentSignal(ChargePaid, ChargeDeclined, CancelRequested);
public readonly union PaymentAnswer(ChargeStarted, ChargeUnavailable);
public readonly union PaymentOutcome(CardPaid, CardFailedForGood, CardPaymentStopped);

[AkkaSerializable(Manifest = "charging-v1")]
public sealed record Charging([property: AkkaField(0)] string Payment,
    [property: AkkaField(1)] int Attempt) : IPaymentPayload;

[AkkaSerializable(Manifest = "waiting-to-retry-v1")]
public sealed record WaitingToRetry([property: AkkaField(0)] string Payment,
    [property: AkkaField(1)] int Attempt) : IPaymentPayload;

[AkkaSerializable(Manifest = "charge-paid-v1", AllowEmpty = true)]
public sealed record ChargePaid : IPaymentPayload;

[AkkaSerializable(Manifest = "charge-declined-v1", AllowEmpty = true)]
public sealed record ChargeDeclined : IPaymentPayload;

[AkkaSerializable(Manifest = "cancel-requested-v1")]
public sealed record CancelRequested([property: AkkaField(0)] string Reason) : IPaymentPayload;

[AkkaSerializable(Manifest = "charge-started-v1")]
public sealed record ChargeStarted([property: AkkaField(0)] string Id) : IPaymentPayload;

[AkkaSerializable(Manifest = "charge-unavailable-v1")]
public sealed record ChargeUnavailable([property: AkkaField(0)] WorkGiveUpReason Reason) : IPaymentPayload;

[AkkaSerializable(Manifest = "card-paid-v1", AllowEmpty = true)]
public sealed record CardPaid : IPaymentPayload;

[AkkaSerializable(Manifest = "card-failed-for-good-v1", AllowEmpty = true)]
public sealed record CardFailedForGood : IPaymentPayload;

[AkkaSerializable(Manifest = "card-payment-stopped-v1")]
public sealed record CardPaymentStopped([property: AkkaField(0)] string Reason) : IPaymentPayload;

[AkkaSerializable(Manifest = "start-charge-v1")]
public sealed record StartCharge([property: AkkaField(0)] string Payment) : IPaymentPayload;

public interface ICardCharges
{
    Task<string> Start(string payment, string deliveryId, CancellationToken ct);
}

public static class CardPaymentWorkflow
{
    public static readonly StepWorkflow<PaymentStep, PaymentSignal, PaymentAnswer, PaymentOutcome> Definition =
        new(new WorkflowName("card-payment"),
            steps: s => s
                .Step<Charging>(enter: step => Work.Issue(new StartCharge(step.Payment)), on: o => o
                    .Answer<ChargeStarted>((step, _, ctx) => ctx.Stay(step))
                    .Answer<ChargeUnavailable>((step, _, ctx) => ctx.Go(new WaitingToRetry(step.Payment, step.Attempt)))
                    .Signal<ChargePaid>((_, _, ctx) => ctx.Finish(new CardPaid()))
                    .Signal<ChargeDeclined>((step, _, ctx) => step.Attempt >= 3
                        ? ctx.Finish(new CardFailedForGood())
                        : ctx.Go(new WaitingToRetry(step.Payment, step.Attempt))))
                .Step<WaitingToRetry>(wait: step => step.Attempt == 1 ? TimeSpan.FromHours(1) : TimeSpan.FromDays(1), on: o => o
                    .Wake((step, ctx) => ctx.Go(new Charging(step.Payment, step.Attempt + 1)))
                    .Signal<ChargePaid>((_, _, ctx) => ctx.Finish(new CardPaid()))
                    .Ignore<ChargeDeclined>())
                .InEveryStep(o => o
                    .Signal<CancelRequested>((_, cancel, ctx) => ctx.Finish(new CardPaymentStopped(cancel.Reason)))),
            effects: e => e
                .Effect((EffectContext context, ICardCharges charges, StartCharge effect) =>
                        charges.Start(effect.Payment, context.Delivery.Id, context.Token),
                    answer: (_, id) => new ChargeStarted(id),
                    gaveUp: (_, failure) => new ChargeUnavailable(failure.Reason),
                    retry: Retry.Every(TimeSpan.FromSeconds(10), attempts: 5)));
}

public sealed class PaymentClockSpecs : DurableStepWorkflowTestKit
{
    private static readonly StepWorkflow<WaitingToRetry, NoMessage, NoMessage, CardPaymentStopped> Workflow =
        new(new WorkflowName("payment-clock"), steps: steps => steps.Step<WaitingToRetry>(
            wait: _ => TimeSpan.FromDays(2),
            on: rules => rules.Wake((_, ctx) => ctx.Finish(new CardPaymentStopped("wait expired")))));

    private readonly InMemoryReminderStorage _store = new();

    protected override IReminderStorage CreateReminderStorage(ActorSystem system) => _store;

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        builder.WithCustomSerializer(PaymentSerializer.CreateSerializerDetails).WithStepWorkflow(Workflow);

    [Fact]
    public async Task The_first_wake_uses_the_test_clock()
    {
        var start = UtcNow.AddDays(-1);
        var due = start.AddDays(2);
        AdvanceClockTo(start);

        var id = new WorkflowId("payment-42");
        var run = Workflow.Ref(Sys, id);
        await run.Start(new WaitingToRetry(id.Value, 1), AskCancellation());
        var reminder = Assert.Single(await _store.GetRemindersForEntityAsync(
            new ReminderEntity(Workflow.Name.Value, id.Value), ct: AskCancellation()));
        Assert.Equal(due, reminder.DueTimeUtc);

        DeliverReminder(reminder);
        Assert.Equal(new CardPaymentStopped("wait expired"), await run.WaitForOutcome(AskCancellation()));
    }
}

public static class StepWorkflowSamples
{
    public static async Task<PaymentOutcome> Start(ActorSystem system, WorkflowId runId, string payment, CancellationToken ct)
    {
        var run = CardPaymentWorkflow.Definition.Ref(system, runId);
        await run.Start(new Charging(payment, 1), ct);
        await run.Signal(new ChargePaid(), "charge-receipt-42", ct);
        var outcome = await run.WaitForOutcome(ct);
        return outcome;
    }

    public static async Task Watch(StepWorkflowRunRef<PaymentStep, PaymentSignal, PaymentOutcome> run,
        Func<StepWorkflowStatus<PaymentStep, PaymentOutcome>, CancellationToken, Task> WriteStatusAsync, CancellationToken ct)
    {
        await foreach (var snapshot in run.WatchStatusAsync(ct))
            await WriteStatusAsync(snapshot.State, ct);
    }

    [AkkaSerializable(Manifest = "waiting-for-review-v1")]
    public sealed record WaitingForReview([property: AkkaField(0)] DateTimeOffset ReviewAt) : IPaymentPayload;

    public static DateTimeOffset? AbsoluteWake(DateTimeOffset due)
    {
        var review = new StepWorkflow<WaitingForReview, NoMessage, NoMessage, CardFailedForGood>(
            new WorkflowName("payment-review"),
            steps => steps.Step<WaitingForReview>(
                wakeAt: step => step.ReviewAt,
                on: rules => rules.Wake((_, ctx) => ctx.Finish(new CardFailedForGood()))));
        return StepScenario.For(review).WhenStarted(new WaitingForReview(due)).WakeAt;
    }

    public static void Scenarios()
    {
        StepScenario.For(CardPaymentWorkflow.Definition)
            .Given(new WaitingToRetry("payment-42", 1))
            .WhenWake()
            .ThenMovedTo(new Charging("payment-42", 2))
            .ThenIssued(new StartCharge("payment-42"));

        var invoice = new EntityDefinition<int, string, int>(
            new EntityTypeName("invoice"), _ => 0,
            (_, payment, ctx) => ctx.Then(CardPaymentWorkflow.Definition.Start(
                new WorkflowId(payment), new Charging(payment, 1))),
            (state, _) => state);

        DeciderScenario.For(invoice)
            .When("payment-42")
            .Start(CardPaymentWorkflow.Definition, new WorkflowId("payment-42"), new Charging("payment-42", 1));

        StepScenario.For(CardPaymentWorkflow.Definition)
            .Given(new Charging("payment-42", 1))
            .WhenGaveUp(new StartCharge("payment-42"), WorkGiveUpReason.RetriesExhausted, "service unavailable")
            .ThenMovedTo(new WaitingToRetry("payment-42", 1));

        var retry = StepScenario.For(CardPaymentWorkflow.Definition)
            .Given(new Charging("payment-42", 1))
            .WhenSignal(new ChargeDeclined())
            .ThenMovedTo(new WaitingToRetry("payment-42", 1));

        Assert.Equal(TimeSpan.FromHours(1), retry.Wait);
    }

}
