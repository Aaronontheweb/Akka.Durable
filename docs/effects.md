# Calling services from an entity

Part of the [Akka.Durable guide](../README.md#guide).

Use `Work.Call` to run a service method after the entity's events commit. The call is stored in the same journal write as the events. Register the service with .NET dependency injection. Each attempt gets a new scope.

```csharp
ctx.Persist(new PaymentRecorded(payment))
    .Then(InvoiceWork.Call((IBillingEvents events) =>
        events.PublishAsync(payment, Durable.Delivery, Durable.Token)));
```

A call without a policy retries until it succeeds. The first wait is one second. It doubles on each failure up to one minute. Set a different wait with `Retry.UntilAcknowledged`. Use `Retry.Backoff` to limit attempts, or `Retry.Once` to make one attempt. Both bounded policies require a give-up continuation.

The service method can await several operations. Make each one safe to repeat. The entire method runs again on each attempt, including when a previous attempt succeeded but lost its answer. Use `Durable.Delivery.Id` as a stable idempotency key and pass `Durable.Token` to cancellable operations.

The runtime stores the operation name and the argument values it takes from the call expression. Configure a serializer for application types passed as arguments. Pin an operation name with `[DurableOperation("invoice.publish.v1")]` before renaming its method.

See [Continuing from an outcome](effects-with-outcomes.md) to handle a result.
