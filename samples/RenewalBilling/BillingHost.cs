using Akka.Durable;
using Microsoft.Extensions.DependencyInjection;

namespace RenewalBilling;

internal static class BillingHost
{
    internal static readonly EntityDefinition<InvoiceState, InvoiceCommand, InvoiceEvent> Invoices =
        new EntityDefinition<InvoiceState, InvoiceCommand, InvoiceEvent>(new EntityTypeName("invoice"),
            _ => new(null, InvoiceStatus.Missing), (state, cmd, ctx) => Invoice.Decide(state, cmd, ctx.EntityId),
            Invoice.Evolve, GaveUp: failure => throw new InvalidOperationException(failure.What))
        .Uses(CardCollection.Flow.Definition);

    internal static readonly EntityDefinition<IntentState, IntentCommand, IntentEvent> Intents = new(
        new EntityTypeName("intent"), _ => new(null, IntentStatus.Missing),
        (state, cmd, ctx) => cmd switch
        {
            BeginCharge begin when begin.Bill.Invoice != ctx.EntityId.Value => ctx.None().Reply(begin, new Ack(false)),
            StopCharge stop when stop.Bill.Invoice != ctx.EntityId.Value => ctx.None().Reply(stop, new Ack(false)),
            _ => PaymentIntent.Decide(state, cmd)
        }, PaymentIntent.Evolve, GaveUp: failure => throw new InvalidOperationException(failure.What));

    internal static void Register(IServiceCollection services, bool singleGrantAttempt)
    {
        var retry = Retry.UntilAcknowledged(TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(500));
        services.AddEffectMethod<ExternalSystems, WriteInvoiceRow, InvoiceCommand>(Invoice.WriteRow, retry)
            .AddEffectMethod<ExternalSystems, ConfirmCard, IntentCommand>(Confirm, retry)
            .AddEffectMethod<ExternalSystems, ReconcileCard, IntentCommand>(Reconcile, retry)
            .AddEffectMethod<IEntityRefs<InvoiceCommand>, RecordPayment>(DeliverInvoice<RecordPayment>, retry)
            .AddEffectMethod<IEntityRefs<InvoiceCommand>, ConfirmNoCharge>(DeliverInvoice<ConfirmNoCharge>, retry)
            .AddEffectMethod<IServiceProvider, NotifyCollection>(Notify, retry)
            .AddEffectMethod<ExternalSystems, GrantPaidTerm>(Grant, singleGrantAttempt ? null : retry);
    }

    private static Task<IntentCommand> Confirm(ExternalSystems systems, ConfirmCard call,
        EffectDelivery delivery, CancellationToken ct) =>
        Task.FromResult<IntentCommand>(systems.Resolve(call.Bill, stop: false));

    private static Task<IntentCommand> Reconcile(ExternalSystems systems, ReconcileCard call,
        EffectDelivery delivery, CancellationToken ct) =>
        Task.FromResult<IntentCommand>(systems.Resolve(call.Bill, stop: true));

    private static async Task DeliverInvoice<T>(IEntityRefs<InvoiceCommand> invoices, T command,
        EffectDelivery delivery, CancellationToken ct) where T : IInvoiceRequest
    {
        var ack = await invoices.Get(new EntityId(command.Bill.Invoice)).Ask(command, ct);
        if (!ack.Accepted) throw new InvalidOperationException($"Invoice refused {typeof(T).Name}.");
    }

    private static async Task Notify(IServiceProvider services,
        NotifyCollection notice, EffectDelivery delivery, CancellationToken ct)
    {
        var reply = await CardCollection.Flow.Get(services, new WorkflowId(notice.Invoice)).Notify(notice.Signal, ct);
        var accepted = reply switch
        {
            Delivered or Held => true,
            WorkflowNotStarted => throw new IOException("Collection start is pending."),
            AlreadyFinished<CollectionEnd> finished => notice.Signal switch
            {
                Paid => finished.Outcome.Outcome == CollectionOutcome.Paid,
                ClosedWithoutCharge => finished.Outcome.Outcome == CollectionOutcome.Closed,
                VoidRequested => finished.Outcome.Outcome is CollectionOutcome.Closed or CollectionOutcome.Paid
            }
        };
        if (!accepted)
            throw new InvalidOperationException($"Invoice {notice.Invoice} and the finished collection disagree about settlement.");
    }

    private static Task Grant(ExternalSystems systems, GrantPaidTerm grant, EffectDelivery delivery, CancellationToken ct)
    {
        systems.Grant(grant.Bill, delivery);
        return Task.CompletedTask;
    }
}
