# Follow a renewal payment through a restart

Start with one customer promise. If the processor takes money for a renewal, the customer gets the paid term, even if a void was pending or the process stopped. This local sample uses an Akka.Persistence SQLite journal and snapshot store, SQLite-backed Akka.Reminders, and a simulated processor and entitlement service in a separate database. No payment credentials are needed.

## Issue an invoice

From the repository root, using the SDK in `global.json`, run:

```sh
dotnet run --project samples/RenewalBilling -- ./billing-demo
```

After `@ready`, enter:

```text
issue inv-42
status inv-42
```

Issuance returns `{"IssuanceAccepted":true}`. A status read may catch the collection in progress. Once it settles, the invoice is `Paid`, the intent is `Captured`, and the workflow outcome is `Paid`. The paid term is in the `access` table of `billing-demo/outside.db`. To reconnect after stopping the host, run the same command with the same directory and enter `status inv-42`. This sample models one renewal invoice and one processor attempt per invoice.

1. Read `IssueCardInvoice` and `AfterRowWrite` in [Invoice.cs](Invoice.cs). The first decision records issuance, requests the row write, and replies to the caller. The second checks the invoice's **current** state. Only a successful write for this bill can start collection. A void before that point prevents the start.
2. Open [CardCollection.cs](CardCollection.cs). The workflow asks the payment intent to begin. While collecting, its receive handles a payment, a definitive close, or a request to void. A stop acknowledgment moves the workflow to `Settling` to wait for the financial outcome. If an ask has no answer, the workflow waits for a signal or a retry deadline. A held void can take it straight to stopping. If the deadline wins, it retries the original attempt.
3. Open `Observe` in [PaymentIntent.cs](PaymentIntent.cs). A processor reply, a webhook, and a lookup after a stop all enter here. A confirmed capture queues the invoice's actual `RecordPayment` command. In `Invoice.ApplyPayment`, accepting that command also records the obligation to grant the paid term. A repeated request for the same bill is safe. If a stop reaches a fresh intent first, it records closure. A delayed begin for that attempt cannot charge the card.
4. Look at [BillingHost.cs](BillingHost.cs) for the external calls and their retry policies. `AddEffectMethod` binds regular methods to the same durable effect routes used by handler classes. The signal sender retries while the invoice's recorded workflow start is still pending. The workflow handles repeated requests to void and the invoice checks the attempt on each financial command.

## Break it deliberately

Build once, then run the fault script from the repository root. It requires Python 3 with its standard SQLite module. Each scenario has a fresh temporary directory. The script starts real host processes and kills them at specific points.

```sh
dotnet build samples/RenewalBilling
python3 samples/RenewalBilling/recovery.py
```

You can also run one named scenario:

```sh
python3 samples/RenewalBilling/recovery.py "restart with lost capture reply"
python3 samples/RenewalBilling/recovery.py "pruned outbox"
```

| Fault | What to look for |
|---|---|
| The invoice row is unavailable | The caller gets an issuance receipt. The intent cannot start yet. |
| A void arrives before the row is written | The row can complete later. The invoice stays voided with zero processor calls. |
| The processor cannot confirm the charge | A void stays pending until the processor confirms closure. |
| A capture webhook arrives after a void request, twice | The invoice records the payment and grants exactly one term. |
| The processor captures the money, the reply is lost, then the host dies | Recovery reconciles the original attempt. The test observes the paid term before sending a new command or reading an actor. |
| The grant succeeds but loses its acknowledgment | The test enables snapshot pruning, waits until the grant's original journal row is gone, and kills the host. It restarts with retries disabled for newly issued grants. The existing outbox item retains its old policy, delivery ID, and attempt count and eventually settles. |
| The intent commits the start but its reply is lost | The workflow journals a void while its ask is outstanding. After a process kill the intent reconciles the existing attempt and closes it. |
| The intent never applies the start | The caller sees the same missing reply. After restart the held void closes the intent before any charge is sent to the processor. |

The invoice owns fulfillment once it records payment. A workflow can finish before the separate entitlement service acknowledges the grant. A provider outage can leave the intent's own deliveries pending until the provider answers. Its stable attempt key keeps retries from applying a second debit.

The simulated processor makes capture and confirmed closure mutually exclusive for one attempt. A cancellation receipt alone cannot authorize the invoice to void. A provider that can report a capture *after* confirming closure needs an additional reconciliation rule.

## Change a workflow that already has customers waiting

Put a business choice that must survive deployment in the start data or checkpoint. For example, a new optional review policy on a renewal can default to direct charge when reading older data. Both paths can share the settlement logic. Keep reading the old manifests and preserve the meaning of awaits already recorded within the active checkpoint. A new definition must be tested against old histories, including a late capture. The restart scenarios here run the same workflow code on both sides of the restart.
