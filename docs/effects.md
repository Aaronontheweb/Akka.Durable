# Calling services from an entity

Part of the [Akka.Durable guide](../README.md#guide).

An effect is a record with the data needed to do the work. Register one handler for each effect type. Pass the registrations in the definition constructor with `effects:`.

```csharp
public sealed record PublishPayment(string PaymentId);

// In the entity constructor
effects: e => e
    .Effect((IBillingEvents events, PublishPayment effect) =>
        events.PublishAsync(effect.PaymentId, Durable.Delivery.Id, Durable.Token))

// In Decide
ctx.Persist(new PaymentRecorded(payment.Id))
    .Then(Work.Issue(new PublishPayment(payment.Id)));
```

The entity writes the effect and its events together. Each attempt resolves the service from a fresh dependency injection scope. Register the effect record with an Akka serializer and the service with .NET dependency injection.

A handler that returns `Task` acknowledges work when it completes. Use the three-type entity definition for work that only needs acknowledgement. The default policy retries until the handler succeeds. Its wait starts at one second and doubles up to one minute.

The whole handler can run again if an attempt loses its answer. Use `Durable.Delivery.Id` as the idempotency key. It stays the same across attempts. Pass `Durable.Token` to operations that can be cancelled.

See [Continuing from an outcome](effects-with-outcomes.md) to map the result and handle it in `OnOutcome`.
