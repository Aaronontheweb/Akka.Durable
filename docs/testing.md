# Testing entities

Part of the [Akka.Durable guide](../README.md#guide).

## Test with your own framework

The core package lets a test inspect the effect records a decision issues.

```csharp
var work = decision.WorkItems().Single();
var effect = (StoredEffect)work.Inspect();
```

The stored shape exposes the payload and bookkeeping.

## Use the xUnit helpers

The `Aaron.Akka.Durable.TestKit` package builds on the same core API. A scenario starts with events, applies them to the initial state and decides one command.

```csharp
var scenario = DeciderScenario.For(Invoice.Definition);
var request = new IssueInvoice(250m, "billing@example.com");
var decision = scenario.When(request)
    .ThenPersisted(new VerificationStarted(request))
    .Issue(new VerifyRecipient(request));
```

Use `.Ask`, `.Signal` and `.Start` to assert the target and request of those kinds of work. The test compares the data without running any service or sending any message.

Feed a service result into the effect's answer mapper and through `Decide`. Give the scenario the events the entity has seen before the answer arrives.

```csharp
scenario.Given(new VerificationStarted(request))
    .WhenAnswered(Assert.Single(decision.Work), (LookupReply)new Known())
    .ThenReplied(request, new InvoiceAccepted(new EntityId("test-entity")));
```

Use `WhenWorkGaveUp(work, reason)` to test a give-up path. If the decision asks for another attempt, check the outcome's `RetryRequested` property.

Use `DurableEntityTestKit` to test the runtime. Register the services the work calls in `ConfigureTestServices`. It hosts entities with a test journal and in-memory reminders. Override `VerifyMessageSerialization` to check serialization of sent messages. Use a real serializing journal to check that pending work survives a restart. See [Versioning entities](entity-versioning.md) for a test that reads a journal written by an older build.
