# Calling services from an entity

Part of the [Akka.Durable guide](../README.md#guide).

An effect is a record with the data needed to do the work. Register one handler for each effect type. Pass the registrations in the definition constructor with `effects:`.

```csharp
public sealed record PublishPayment(string PaymentId);

// In the entity constructor
effects: e => e
    .Effect((EffectContext context, IBillingEvents events, PublishPayment effect) =>
        events.PublishAsync(effect.PaymentId, context.Delivery.Id, context.Token))

// In Decide
ctx.Persist(new PaymentRecorded(payment.Id))
    .Then(Work.Issue(new PublishPayment(payment.Id)));
```

The entity writes the effect and its events together. Each attempt resolves the service from a fresh dependency injection scope. Register the effect record with an Akka serializer and the service with .NET dependency injection.

A handler that returns `Task` acknowledges work when it completes. Use the three-type entity definition for work that only needs acknowledgement. The default policy retries until the handler succeeds. Its wait starts at one second and doubles up to one minute.

Every handler takes the attempt's `EffectContext` as its first parameter. After it come the service, which the host resolves from dependency injection, and the effect record. A handler that needs no service takes only the context and the effect.

The whole handler can run again if an attempt loses its answer. Use `context.Delivery.Id` as the idempotency key. It stays the same across attempts. Pass `context.Token` to operations that can be cancelled. The token is cancelled when the attempt runs past its time-out. An attempt that keeps running holds up the next work for the same receiver until it ends.

See [Continuing from an outcome](effects-with-outcomes.md) to map the result and handle it in `OnOutcome`.
