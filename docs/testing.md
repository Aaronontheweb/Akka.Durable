# Testing entities

Part of the [Akka.Durable guide](../README.md#guide).

## Test with your own framework

The core package lets a test inspect the effect records a decision issues.

```csharp
var work = decision.WorkItems().Single();
var effect = (StoredEffect)work.Inspect();
```

The stored shape exposes the payload and bookkeeping.

## Add TestKit to a test project

Add `Aaron.Akka.Durable.TestKit` for decision tests and stored work checks. It works with any test framework. A failed assertion throws `DurableTestException` and shows the expected and actual values.

This example creates an xUnit v3 project with the .NET 11 SDK.

```sh
dotnet new xunit --xunit-version v3 -n FirstEntity.Tests -f net11.0
cd FirstEntity.Tests
dotnet add reference ../FirstEntity/FirstEntity.csproj
dotnet add package Aaron.Akka.Durable.TestKit --prerelease
```

The examples below use the shipment entity from [Build your first C# entity](first-entity.md).

## Test a decision

A scenario applies prior events to the initial state and runs one decision. `DeciderScenario.For` checks askable command cases and missing effect registrations the same way the host does. Pass your service provider to `DeciderScenario.For(definition, services)` to check the services too. The host reports all missing effect services grouped by entity. The scenario checks for explicit effect manifests by default. Pass `requireExplicitNames: false` to allow names derived from CLR types.

```csharp
var request = new BookShipment("Oslo");
var scenario = DeciderScenario.For(Shipment.Definition);
var decision = scenario.When(request)
    .ThenPersisted(new BookingStarted())
    .Issue(new BookCourier(request));
```

Use `SingleEffect<BookCourier>()` to select the only work item of that type, even if the decision issues other work. Pass the result to `WhenAnswered`. The effect registration supplies the expected result type. Give the scenario the events that the entity has seen when the answer arrives.

```csharp
var work = decision.SingleEffect<BookCourier>();

scenario.Given(new BookingStarted())
    .WhenAnswered(work, "TRK-1")
    .ThenReplied(request, new BookingReply("TRK-1"));
```

Use `WhenAnswered(work)` for a handler that returns `Task` and maps completion to an outcome. Use `WhenWorkGaveUp(work, reason)` for give-up. If `OnOutcome` requests another attempt, check `RetryRequested`. Use `.Ask`, `.Signal` and `.Start` to check the target and payload of other kinds of work.

For a step workflow, pass its definition, run ID and initial step record to `.Start`. See the [step start assertion](step-workflows.md#test-a-step). Pass `WhenAnswered(work, WorkflowSignalStatus.Closed)` to test the `notDelivered:` outcome of a signal to a closed run.

`Given` creates a new scenario with the supplied events. You can use the original scenario for another test branch.

Use `ThenIgnored`, `ThenUnhandled` or `ThenStashed` to check how the decider handles a message. Use `ThenPersisted` or `ThenNothingPersisted` to check events. Use `ThenNoWork` to check that it issues no durable work. `ThenEffects` checks the types of the remaining effects in order and excludes replies and failures sent to the asker. Use `ThenReplied` to check a reply value. Use `ThenFailed(reason)` or `ThenFailed(predicate)` to check an ask failure.

## Test a step workflow

Use `StepScenario.For` to test rules without a host. After a move or start, inspect `Wait` for a relative wait or `WakeAt` for an absolute date.

```csharp
StepScenario.For(CardPaymentWorkflow.Definition)
    .Given(new Charging("payment-42", 1))
    .WhenGaveUp(new StartCharge("payment-42"), WorkGiveUpReason.RetriesExhausted, "service unavailable")
    .ThenMovedTo(new WaitingToRetry("payment-42", 1));
```

`WhenGaveUp(effect, reason, error)` runs the effect's `gaveUp:` mapper. It sends the mapped answer to the current step. Use `WhenAnswer` when you already have an answer.

## Test a hosted entity

Add `Aaron.Akka.Durable.TestKit.Xunit` to an xUnit v3 project for hosted tests. It includes the neutral package as a dependency. Both packages use the `Akka.Durable.TestKit` namespace.

`DurableEntityTestKit` gives each test a test journal and in-memory reminders. Register the entity and its serializer in `ConfigureEntities`. Register the service implementations used by effects in `ConfigureTestServices`.

```csharp
public sealed class ShipmentSpecs(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
        services.AddSingleton<ICourier, FakeCourier>();
        services.AddSingleton<INotifier, FakeNotifier>();
    }

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        builder.WithCustomSerializer(ShipmentSerializer.CreateSerializerDetails)
            .WithDurableEntity(Shipment.Definition);

    [Fact]
    public async Task Booking_returns_the_tracking_number()
    {
        var shipment = EntityRef<ShipmentCommand>("shipment-42");
        var reply = await shipment.Ask(new BookShipment("Oslo"), AskCancellation());
        Assert.Equal(new BookingReply("TRK-1"), reply);
    }

    private sealed class FakeCourier : ICourier
    {
        public Task<string> Book(string destination, string deliveryId, CancellationToken ct) =>
            Task.FromResult("TRK-1");
    }

    private sealed class FakeNotifier : INotifier
    {
        public Task Send(string destination, string tracking, CancellationToken ct) => Task.CompletedTask;
    }
}
```

Override `VerifyMessageSerialization` to check serialization of sent messages. Use a serializing journal to check that pending work survives a restart. See [Versioning entities](entity-versioning.md) for a test that reads a journal written by an older build.
