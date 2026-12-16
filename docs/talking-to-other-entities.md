# Talking to other entities

Part of the [Akka.Durable guide](../README.md#guide).

Use `At(id)` on the target entity's definition to address it from a decision. The request commits with the sending entity's events. Host both entity types with `WithDurableEntity`.

```csharp
ctx.Persist(new PaymentSent(payment))
    .Then(Invoice.Definition.At(payment.InvoiceId).Ask(new RecordPayment(payment.Amount)));
```

To handle a typed reply, issue an effect record with the destination and command data. Pass the handler in the issuing entity constructor with `effects:`. Use `EffectContext.Ask` in the handler and map its reply to an outcome. Handle it in `OnOutcome`.

```csharp
effects: e => e
    .Effect((EffectContext context, ReadStock effect) =>
            context.Ask(Stock.Definition.At(new EntityId(effect.Item)), new GetStock()),
        answer: (effect, reply) => new StockRead(effect.Item, reply.Available))
```

The target can receive the command again when the sender uses a retry policy. Include a business key in the command so the target can recognize a repeat. When `Decide` handles a reply such as `TryAgain`, return `ctx.RetryLater()` to try the same request again under its policy.
