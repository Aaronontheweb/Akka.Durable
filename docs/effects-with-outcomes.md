# Continuing from an outcome

Part of the [Akka.Durable guide](../README.md#guide).

Pass a named static method to `then:` to decide what a service answer means. The method gets the current state, the answer, the value passed in `with:`, and a decision context. A `Task` method completes with no answer value.

```csharp
InvoiceWork.Call((IRecipientDirectory directory) => directory.LookupAsync(issue.Recipient, Durable.Token),
    Retry.Once, with: issue, then: OnLookup, gaveUp: OnLookupFailed);
```

`gaveUp:` takes the state, the value passed in `with:`, and the context. Add a `WorkGiveUpReason` parameter after the state when the decision needs to distinguish a rejected guard, an expired deadline and exhausted retries.

The state can change while work is outstanding. Use `@while:` to check the current state before each attempt and `notAfter:` to set the last time the runtime can send it. A try at that time is allowed. If a check stops delivery, the runtime invokes the give-up continuation when one is supplied.

Return `ctx.RetryLater()` by itself when the reply asks for the same request again. The original work keeps its ID and policy. Return a decision with `Then(nextWork)` when the next call depends on the answer.

See the [invoice tutorial](invoice-tutorial.md) for the decision and continuation together.
