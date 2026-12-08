# Continuing from an outcome

Part of the [Akka.Durable guide](../README.md#guide).

Map a handler's result to a concrete command case on the effect registration.

```csharp
.Effect((IRecipientDirectory directory, VerifyRecipient effect) =>
        directory.LookupAsync(effect.Request.Recipient, Durable.Token),
    answer: (effect, result, arrival) =>
        new RecipientChecked(effect.Request, result, arrival.UtcNow),
    gaveUp: (effect, failure) => new RecipientCheckFailed(effect.Request, failure.Reason),
    retry: Retry.Once)
```

Add the outcome cases to the command protocol and handle them in `Decide`. Bind serializers for the effect and outcome records. For a `Task` handler, use `answer: (effect, arrival) => ...` to map success without a result value.

The work runtime checks the work ID and attempt before it maps an outcome. It then calls `Decide` with the command. A plain message with an outcome case is refused. The mapper and `Decide` receive the same arrival time in `UtcNow`. In `Decide`, `ctx.Work` holds the delivery for an outcome.

Use `@while: (state, effect) => ...` to check current state before an attempt. Use `notAfter: effect => ...` to set the last allowed time. A try at that time is allowed. A give-up can report `GuardRejected`, `DeadlineExpired` or `RetriesExhausted`.

Return `ctx.RetryLater()` by itself to try the same effect again. To order two effects, issue the second when `Decide` handles the first answer.

See the [invoice tutorial](invoice-tutorial.md) for the registration and decision together.
