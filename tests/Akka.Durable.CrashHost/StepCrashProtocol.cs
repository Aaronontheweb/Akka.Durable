using Akka.Serialization.V2;

namespace Akka.Durable.CrashHost;

public interface ICrashProtocol;

[AkkaSerializer<ICrashProtocol>("durable-crash-test", 22942)]
public sealed partial class CrashSerializer : AkkaSerializer;

[AkkaSerializable(Manifest = "crash-start-charge-v1", AllowEmpty = true)]
public sealed record StartCharge : ICrashProtocol;

[AkkaSerializable(Manifest = "crash-approve-v1")]
public sealed record Approve([property: AkkaField(0)] string Value) : ICrashProtocol;

[AkkaSerializable(Manifest = "crash-confirm-v1")]
public sealed record Confirm([property: AkkaField(0)] string Value) : IReplies<Confirm, Confirmed>, ICrashProtocol;

[AkkaSerializable(Manifest = "crash-confirmed-v1")]
public sealed record Confirmed([property: AkkaField(0)] string Value) : ICrashProtocol;

[AkkaSerializable(Manifest = "crash-replied-v1")]
public sealed record Replied([property: AkkaField(0)] string Value) : ICrashProtocol;

[AkkaSerializable(Manifest = "crash-reply-count-v1")]
public sealed record ReplyCount([property: AkkaField(0)] int Count) : ICrashProtocol;

public static class CrashEntity
{
    public static readonly EntityDefinition<ReplyCount, Confirm, Replied> Definition = new(
        new EntityTypeName("crash-entity"), _ => new(0),
        (_, confirm, ctx) => ctx.Persist(new Replied(confirm.Value)).Reply(confirm, new Confirmed(confirm.Value)),
        (state, _) => new(state.Count + 1));
}

[AkkaSerializable(Manifest = "crash-charged-v1")]
public sealed record Charged([property: AkkaField(0)] string Value) : ICrashProtocol;

[AkkaSerializable(Manifest = "crash-confirmation-v1")]
public sealed record Confirmation([property: AkkaField(0)] string Charge, [property: AkkaField(1)] string Approval) : ICrashProtocol;

[AkkaSerializable(Manifest = "crash-payment-outcome-v1")]
public sealed record PaymentOutcome([property: AkkaField(0)] string Value) : ICrashProtocol;

public readonly union CrashStep(StartCharge, Charged, Confirmation);
public readonly union CrashAnswer(Charged, Confirmed);

public static class CrashWorkflow
{
    public static readonly StepWorkflow<CrashStep, Approve, CrashAnswer, PaymentOutcome> Definition =
        new(new WorkflowName("crash-payment"), steps => steps
            .Step<StartCharge>(enter: Work.Issue, on: rules =>
                rules.Ignore<Approve>().Answer<Charged>((_, charge, ctx) => ctx.Go(charge)))
            .Step<Charged>(on: rules => rules.Signal<Approve>((step, approval, ctx) =>
                ctx.Go(new Confirmation(step.Value, approval.Value))))
            .Step<Confirmation>(enter: Work.Issue, on: rules => rules.Ignore<Approve>()
                .Answer<Confirmed>((step, reply, ctx) => ctx.Finish(new PaymentOutcome($"{step.Charge}/{reply.Value}")))),
            effects => effects
                .Effect((EffectContext context, CrashProvider provider, StartCharge _) => provider.Charge(context.Delivery, context.Token),
                    answer: (_, paid) => new Charged(paid),
                    retry: Retry.UntilAcknowledged(TimeSpan.FromMilliseconds(30), TimeSpan.FromMilliseconds(30)))
                .Effect((EffectContext context, Confirmation step) =>
                        context.Ask(CrashEntity.Definition.At(new EntityId("order")), new Confirm(step.Approval)),
                    answer: (_, reply) => reply));
}

public sealed class CrashProvider(string file, bool block)
{
    public TaskCompletionSource Called { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public async Task<string> Charge(WorkDelivery delivery, CancellationToken cancellationToken)
    {
        await File.AppendAllTextAsync(file, delivery.Id + Environment.NewLine, cancellationToken);
        Called.TrySetResult();
        if (block) await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
        return "paid";
    }
}
