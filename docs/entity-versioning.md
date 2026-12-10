# Versioning entities

Part of the [Akka.Durable guide](../README.md#guide).

An entity recovers by reading events and pending effect records. Keep the serializer manifests stable. Give new fields new indexes and choose defaults that preserve the old meaning. Keep each existing field's index and meaning.

Rename the service, its method or the entity's implementation freely when the registered effect type still reads under its manifest and the entity keeps its durable name. Pending records use the new registration, including its retry policy, guard and deadline.

## Update stored work on read

A missing effect registration fails recovery. The error names the effect type and the registration to add. Recovery waits one second before retrying. Each failure doubles that wait up to 30 seconds. Restore the registration or adapt the record.

Bind an Akka.Persistence `IReadEventAdapter` to `StoredEffect` when the pending payload needs a deliberate conversion.

```csharp
public IEventSequence FromJournal(object entry, string manifest) =>
    entry is StoredEffect { Effect: CheckRecipientV1 old } effect
        ? EventSequence.Single(effect with { Effect = new CheckRecipient(old.Address) })
        : EventSequence.Single(entry);
```

The old serializer must still read the old record. An adapter runs on journal replay. A snapshot can also contain pending work. Keep the required journal history and recover from it without a snapshot that covers the rows the adapter needs.

## Test with data from the old build

Add `Aaron.Akka.Durable.TestKit.Xunit` to use the SQLite journal fixture. Run the old build with `JournalFixture.CaptureAsync`. Issue the effect, assert it is pending, then stop the writer and close its connections. Keep the captured SQLite file with your tests.

Run the new build with `JournalFixture.RecoverAsync` against a copy of that file. Read the entity to activate it. Check the recovered state and pending work. Let the effect finish and check the answer's events.
