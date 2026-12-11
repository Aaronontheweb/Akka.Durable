# Workflow tutorial

Durable await is obsolete and is removed in 0.2.0-beta.1. See [Step workflows](step-workflows.md).

The [invoice tutorial](invoice-tutorial.md) shows how an invoice accepts payment. This page adds a short process that arranges card collection and waits for the payment intent to report a result. The payment intent still decides whether it can charge the card.

## Describe the process

Use a closed signal union. Each signal carries the values the workflow needs at its wait.

```csharp
public sealed record CollectionInput(string Invoice, EntityId Intent, DateTimeOffset ReviewAt, int Version = 0);
public sealed record ChargeSucceeded(string PaymentId);
public sealed record ChargeFailed(string Reason);
public sealed record VoidRequested(string Reason, string By);
public readonly union CollectionSignal(ChargeSucceeded, ChargeFailed, VoidRequested);

public sealed record Collected(string PaymentId);
public sealed record CollectionStopped(string Reason, string By);
public sealed record NeedsReview(string Reason);
public readonly union CollectionOutcome(Collected, CollectionStopped, NeedsReview);
```

Ask the intent to start an attempt. Write progress through a DI service. Wait for the result or the date when an operator should look at the invoice.

```csharp
public sealed class CollectInvoice(IInvoiceRows rows)
    : Workflow<CollectionInput, CollectionSignal, CollectionOutcome>
{
    public static readonly WorkflowType<CollectionInput, CollectionSignal, CollectionOutcome> Definition =
        Define<CollectInvoice>("invoice-collection");

    protected override async Durable<CollectionOutcome> Run(CollectionInput input, WorkflowContext<CollectionSignal> ctx)
    {
        var opened = await ctx.Entity(PaymentIntent.Definition.At(input.Intent))
            .Ask(new BeginAttempt(input.Invoice));
        if (opened.Value is AttemptRefused refused)
            return new NeedsReview(refused.Reason);

        await ctx.Call(() => rows.CollectionStarted(input.Invoice, Durable.Delivery, Durable.Token))
            .Describe("Show that card collection started");

        return (await ctx.Wait(until: input.ReviewAt)) switch
        {
            WorkflowSignal<CollectionSignal> signal => signal.Signal switch
            {
                ChargeSucceeded paid => new Collected(paid.PaymentId),
                ChargeFailed failed => new NeedsReview(failed.Reason),
                VoidRequested stop => new CollectionStopped(stop.Reason, stop.By),
            },
            WorkflowDeadline => new NeedsReview("No result from the payment intent"),
        };
    }
}
```

The example uses the application's `PaymentIntent`, `BeginAttempt` and `IInvoiceRows`. Bind serializers for the messages when you host it. The row writer can use the work ID to recognize a retry. The intent should recognize a repeat of the same collection attempt. A payer's response can arrive during the row write. The runtime keeps it in the inbox until the wait.

## Connect it to the invoice

The invoice can start collection when it decides the invoice is ready. The workflow outcome returns to the entity as an effect outcome command. See [Starting a workflow from an entity](starting-a-workflow-from-an-entity.md).
