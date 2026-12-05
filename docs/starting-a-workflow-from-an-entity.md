# Starting a workflow from an entity

Part of the [Akka.Durable guide](../README.md#guide).

Host the workflow with `WithDurableWorkflow`. Use its definition to build a start request in an entity's decision. The input must match the workflow's input type.

```csharp
ctx.Persist(new InvoiceIssued(invoice))
    .Then(ReminderCampaign.Definition.Start(campaignId, new CampaignInput(invoice)));
```

Choose the workflow ID from a business key. A repeat start with the same ID reaches the same workflow. The runtime retries until the workflow acknowledges the start. In alpha.1 the start ends on acknowledgement. Outcome continuations are planned for alpha.2.

Send a signal to a running workflow by its ID. The signal must belong to the workflow's protocol.

```csharp
ctx.Persist(new PaymentRecorded(payment))
    .Then(ReminderCampaign.Definition.Of(campaignId).Signal(new InvoicePaid()));
```

The workflow acknowledges signals it has already received. If the signal arrives while the workflow has work in flight, it holds the signal until it can decide it. Use a signal case defined by the workflow to request cancellation.
