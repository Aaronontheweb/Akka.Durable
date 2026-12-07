# Versioning entities

Part of the [Akka.Durable guide](../README.md#guide).

An entity recovers by reading events and pending work. Keep stored types extend-only. Give new fields new indexes and choose defaults that preserve the old meaning. Keep an old field's index and meaning when you add another field.

## Update stored work on read

A service operation has a stored name. A continuation has one too. Keep the names stable with `[Durable("name")]`. If recovery cannot find a stored method, it logs the name and how to fix it. The entity stays unavailable and retries recovery after one second. The wait doubles after each failure up to 30 seconds. Commands and reminder deliveries cannot shorten the wait. Restore the method or use a read adapter to repair the reference.

Use an Akka.Persistence `IReadEventAdapter` when you need to change an event or a pending call. Bind it to the affected types on the journal.

```csharp
public sealed class InvoiceUpgrade : IReadEventAdapter
{
    public IEventSequence FromJournal(object entry, string manifest)
    {
        if (entry is StoredCall { Options.Then: { Name: "invoice.verified.v1" } old } call)
        {
            var next = old with { Name = "invoice.verified.v2" };
            return EventSequence.Single(call with { Options = call.Options with { Then = next } });
        }

        return EventSequence.Single(entry);
    }
}
```

This change assumes that both continuations use pins and have the same signature. They can live on different types. If the argument or context shape changes, update those values and the stored method reference together. Apply the same technique to domain events that need conversion. In Akka.Persistence.Sql hosting, bind with `journalBuilder: journal => journal.AddReadEventAdapter<InvoiceUpgrade>("invoice-upgrade", [typeof(StoredCall)])`.

An event adapter runs on journal replay. A snapshot can also contain pending work. For a migration using a read event adapter, keep the required journal history and recover from it without a snapshot that covers the entries you need to update. Check an entity's outstanding names with `GetPendingWorkAsync()`.

## Test with data from the old build

In the old build, use `JournalFixture.CaptureAsync` to run a writer against a temporary SQLite journal. Issue the work, assert that it is pending, then stop the writer and close its connections. Keep the captured file with your tests.

In the new build, use `JournalFixture.RecoverAsync` to run against a copy of that file. Bind the read adapter when you start the reader. Read the entity to activate it. Check the recovered state and the pending names. Let the request finish, then check the continuation's events.
