# Testing entities

Part of the [Akka.Durable guide](../README.md#guide).

## Test with your own framework

The core package lets a test read work and feed an outcome into a continuation. Pass the entity's current state and a decision context, just as the runtime does.

```csharp
var work = decision.WorkItems().Single();
var call = (StoredCall)work.Inspect();
var next = work.Answer(currentState, ctx, (LookupReply)new Known());
```

The stored work shape exposes arguments, targets, context and retry settings. Use `work.GiveUp(currentState, ctx, reason)` for a give-up. A handled decision's `RetryRequested` property tells you whether the continuation asked for another try.

## Use the xUnit helpers

The `Aaron.Akka.Durable.TestKit` package builds on the same core API. A scenario starts with events, applies them to the initial state and decides one command.

```csharp
var scenario = DeciderScenario.For(Invoice.Definition);
var request = new IssueInvoice(250m, "billing@example.com");
var decision = scenario.When(request)
    .ThenPersisted(new VerificationStarted(request))
    .Call<IRecipientDirectory>(directory => directory.LookupAsync(request.Recipient, Durable.Token));
```

Use `.Ask`, `.Signal` and `.Start` to assert the target and request of those kinds of work. The test compares the data without running any service or sending any message.

Feed an answer into the work's continuation. Give the scenario the events the entity has seen before the answer arrives.

```csharp
scenario.Given(new VerificationStarted(request))
    .WhenAnswered(Assert.Single(decision.Work), (LookupReply)new Known())
    .ThenReplied(request, new InvoiceAccepted(new EntityId("test-entity")));
```

Use `WhenWorkGaveUp(work, reason)` to test a give-up path. If the continuation asks for another attempt, check the outcome's `RetryRequested` property.

Use `DurableEntityTestKit` to test the runtime. Register the services the work calls in `ConfigureTestServices`. It hosts entities with a test journal and in-memory reminders. Override `VerifyMessageSerialization` to check serialization of sent messages. Use a real serializing journal to check that pending work survives a restart. See [Versioning entities](entity-versioning.md) for a test that reads a journal written by an older build.
