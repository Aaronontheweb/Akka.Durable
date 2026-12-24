# Checkout sample (F#)

An order takes payment through a workflow. The same sample is in C# in [Checkout.CSharp](../Checkout.CSharp/README.md).

- The `Order` entity places an order. It starts a `payment` workflow run with the order's ID and replies at once. It waits for the run's outcome.
- The payment provider calls back with a receipt. The order passes it to its run as a `PaymentReceived` signal. If the run has not started yet, the signal waits for it.
- The run waits up to an hour for the payment. If none comes, the run finishes as `PaymentExpired`.
- When the payment comes, the run asks the payment gateway to confirm it, then finishes as `PaymentSettled`. If the gateway stays down or never answers after ten attempts, the run finishes as `PaymentFailed`.
- The order records the run's outcome as `OrderPaid`, `OrderExpired` or `OrderFailed`.

The order learns the outcome by asking the run again until it has finished. The answer can come up to a minute after the run finishes.

The journal and the reminders are in memory, so nothing else needs to run.

`PlaceOrder` replies with the order's state itself: the union already says where the order stands. The C# sample replies with an `OrderReply` record. Each case of the F# state keeps only what it needs, so `Paid` drops the total that the C# state record keeps.

| Project | Contents |
| --- | --- |
| `Checkout.FSharp.Protocol` | `PaymentProtocol.fs` and `OrderProtocol.fs`: the stored records and unions |
| `Checkout.FSharp.Serialization` | A one-line C# project. The serializer generator runs on C# only, so it reads the F# protocol from here. |
| `Checkout.FSharp` | `PaymentWorkflow.fs`, `Order.fs`, and `Program.fs` with the host and a paid order from start to finish |

## Run it

```text
dotnet run --project samples/Checkout.FSharp
```

```text
order-42 is Placed 99.95M
order-42 is Paid "confirmed-receipt-7"
```

## Test it

```text
dotnet test --project samples/Checkout.FSharp.Tests
```

`DecisionTests` run the definitions as plain functions. `HostedTests` run the order and the workflow together, and deliver the hour-long wait from the reminder store.

## Read more

- [Step workflows](../../docs/step-workflows.md)
- [Starting a workflow from an entity](../../docs/starting-a-workflow-from-an-entity.md)
- [Testing](../../docs/testing.md)
- [Workflows in F#](../../docs/workflows-in-fsharp.md)
- [Entities in F#](../../docs/entities-in-fsharp.md)
