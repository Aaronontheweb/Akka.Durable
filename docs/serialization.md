# Serialization

Part of the [Akka.Durable guide](../README.md#guide).

The journal stores events and work records. A snapshot store holds snapshots and a reminder store holds scheduled commands. In a cluster, commands, replies and state reads cross the network. All of them are serialized with [Akka.Serialization.V2](https://getakka.net/articles/serialization/source-generated-serialization.html):

- **Give the union itself a manifest, as well as each case.** With `[AkkaSerializable(Manifest = "...")]` on the union, a union value round-trips as the union. That's what the entity's handlers match on.
- **Give effects explicit manifests.** The journal stores each effect record with the events that issued it. Keep its manifest when you rename the type. Hosting checks effect manifests by default. Pass `requireExplicitNames: false` to allow names derived from CLR types.
- **Register the serializer** next to the entity: `akka.WithCustomSerializer(InvoiceSerializer.CreateSerializerDetails)`.
- **`WithDurableEntity` checks this at startup.** If `TState`, `TCommand` or `TEvent` would fall back to the default JSON serializer, the host fails to start and the error names the types. Akka.Durable registers its own serializer (id 22560) for the framework's messages.
- **Recovery fails on an entry it can't read** rather than continuing with missing state. `EntityOptions.SkipUnrecognizedJournalEntries` lets an entity skip such entries, logging an error for each. An `IReadEventAdapter` on the journal can repair or drop them instead.
- **Work is journaled.** An entity writes a request in the same batch as the decision's events. The framework handles common scalar arguments and carried context. Bind serializers for custom arguments and context, target commands, signals and start inputs. The entity checks these values before writing the decision. The library stores the headers and retry policy with the request.
- **Work records count toward the sequence number.** The journal records work requests, later attempts and settlement. A snapshot holds the state and pending work. Use [Entity versioning](entity-versioning.md) when changing a stored effect record.
- **Timers live in the reminder store.** A timer's command needs a serializer. The journal contains no timer records.
- **Workflows keep their work in their state.** The workflow engine derives its work from that state. It records attempts as workflow events when work has a retry policy.

## Values carried by work

Call arguments and `with:` values can be `null`, strings, characters, booleans, fixed-width integers, `float`, `double`, `decimal`, `Guid`, `DateTime`, `DateTimeOffset` or `TimeSpan` without an application binding.

For a custom value, use its existing Akka serializer. If it already has an Akka serialization schema as a nested value, give it a top-level manifest and add `[AkkaSerializerIncludes<YourValue>]` to your registered serializer. This binds the existing type without adding an interface or another record. Enums and other types outside the built-in list still need a serializer when they cross this boundary directly.

## Reading the journal

A projection or a migration tool that reads the journal sees Akka.Durable's own records between your events: an entity's work records, a workflow's events, and the envelope of a snapshot. Each of them implements the public marker `IDurableJournalRecord`, and your events never do. Skip them, or select them, with one type test:

```csharp
if (entry is IDurableJournalRecord) continue; // the library's own record
```

Read event adapters can update the public stored work records during recovery. See [Entity versioning](entity-versioning.md).

## Changing stored types

Stored events and snapshots are a long-lived contract, so evolve these types by extension only:

- **Add, don't change.** New fields must be nullable. New union cases and new messages must be deployed to every reader before any node writes them.
- **Never change or reuse a manifest or a field index**, and never remove a union case that may already be in a journal. Mark it `[Obsolete]`, stop writing it, and keep handling it in `Evolve`.
- **Case order doesn't matter;** cases are matched by manifest. Renaming a C# type is safe as long as its manifest stays the same.
- **Switching a union to a closed record hierarchy, or back,** changes the top-level manifest. Treat it as a migration.

---

Next: [Hosting](hosting.md)
