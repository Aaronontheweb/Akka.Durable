# Continuing from an outcome

Part of the [Akka.Durable guide](../README.md#guide).

Give your entity a separate type for effect outcomes. Pass `OnOutcome` to `EntityDefinition<TState, TCommand, TEvent, TOutcome>`. Register effects only in the constructor with `effects:`. Both mappers must return `TOutcome`.

```csharp
public readonly union InvoiceOutcome(RecipientChecked, RecipientCheckFailed);

// In the entity constructor
effects: e => e
    .Effect((IRecipientDirectory directory, VerifyRecipient effect) =>
            directory.LookupAsync(effect.Request.Recipient, Durable.Token),
        answer: (effect, result) => new RecipientChecked(effect.Request, result),
        gaveUp: (effect, failure) => new RecipientCheckFailed(effect.Request, failure.Reason),
        retry: Retry.Once)
```

The runtime checks the work ID and attempt before it maps the outcome. It then calls `OnOutcome` with the current state. Read the arrival time from `ctx.UtcNow` and the work ID and attempt from `ctx.Work`. The outcome stays in memory. The journal stores the effect and any events that the decision produces.

A handler that returns `Task` can use `answer: effect => ...` to map success. Omit `answer:` when completion is enough.

Use `guard: (state, effect) => ...` to check current state before an attempt. Use `notAfter: effect => ...` to set the last allowed time. A try at that time is allowed. Each option requires `gaveUp:`. A give-up can report `GuardRejected`, `DeadlineExpired`, `RetriesExhausted` or `OutcomeUnknown`.

`OutcomeUnknown` means that the last allowed attempt started and its result never arrived. The attempt timed out, or the process stopped before the result was applied. The service may have done the work. Check with the service or record that the result is unknown.

Read `definition.RegisteredEffects` to inspect the effect types, manifests, retry policies, guards and give-up mappers. Call `DeadlineFor(effect)` on a registration to get the deadline for that value. It returns null when the effect has no deadline.

## Answer the waiting caller

Use `ctx.Fail(request, reason)` when the reply type has no failure case. The waiting `Ask` throws `EntityRequestFailedException` with the reason. Pass the original request from the outcome, as you do for `Reply`. The actor keeps the waiting asker in memory until it stops. The journal stores any events that the decision produces and the effect settlement.

Use a failure case in your reply type when callers should handle a business result as part of the normal reply. For example, a rejected address can be a reply case. If the outcome is unknown, tell the caller that the result is unknown so it can check before repeating the request.

Handle each outcome case. Return `ctx.Ignore()` when you want to acknowledge an outcome without a change. Return `ctx.RetryLater()` by itself to try a successful effect again. To order two effects, issue the second from `OnOutcome` when it handles the first answer.

If an outcome mapper or `OnOutcome` throws, a waiting `Ask` fails with an exception. Returning `ctx.Unhandled()` from `OnOutcome` also fails the ask. The actor keeps the result and runs the mapper and decision again. It writes nothing for each failed decision. See [Work and outcomes](work-and-continuations.md) for the retry and recovery rules.

See the [invoice tutorial](invoice-tutorial.md) for the registration and decisions together.
