# Checkout sample (C#)

An order takes payment through a workflow. The same sample is in F# in [Checkout.FSharp](../Checkout.FSharp/README.md).

- The `Order` entity places an order. It starts a `payment` workflow run with the order's ID and replies at once. It waits for the run's outcome.
- The payment provider calls back with a receipt. The order passes it to its run as a `PaymentReceived` signal. If the run has not started yet, the signal waits for it.
- The run waits up to an hour for the payment. If none comes, the run finishes as `PaymentExpired`.
- When the payment comes, the run asks the payment gateway to confirm it, then finishes as `PaymentSettled`. If the gateway stays down or never answers after ten attempts, the run finishes as `PaymentFailed`.
- The order records the run's outcome as `OrderPaid`, `OrderExpired` or `OrderFailed`.

The order learns the outcome by asking the run again until it has finished. The answer can come up to a minute after the run finishes.

The journal and the reminders are in memory, so nothing else needs to run.

| File | Contents |
| --- | --- |
| `PaymentProtocol.cs` | The payment workflow's records and unions |
| `OrderProtocol.cs` | The order's state, commands and events |
| `CheckoutSerializer.cs` | The serializer that covers every stored type |
| `PaymentWorkflow.cs` | The payment workflow's steps and its effect |
| `Order.cs` | The order entity |
| `Program.cs` | The host and a paid order from start to finish |

## Run it

```text
dotnet run --project samples/Checkout.CSharp
```

```text
order-42 is Placed { Total = 99.95 }
order-42 is Paid { Confirmation = confirmed-receipt-7 }
```

## Test it

```text
dotnet test --project samples/Checkout.CSharp.Tests
```

`DecisionTests` run the definitions as plain functions. `HostedTests` run the order and the workflow together, and deliver the hour-long wait from the reminder store.

## Read more

- [Step workflows](../../docs/step-workflows.md)
- [Starting a workflow from an entity](../../docs/starting-a-workflow-from-an-entity.md)
- [Testing](../../docs/testing.md)
