# Sending commands

Part of the [Akka.Durable guide](../README.md#guide).

Inject `IEntityRefs<InvoiceCommand>` as shown in the [README](../README.md#inject-it-send-a-message), then call `Get(id)` to address an invoice. Getting a reference is cheap and does not activate the entity; the first `Ask` or `Tell` does. On activation, a new ID starts from `InitialState`, and an existing entity recovers from its journal and snapshot.

Use the same ID for later commands to the same invoice, and a different ID for another invoice. Calling `Get` again does not reset its state. `Ask` waits for a reply; `Tell` sends without waiting for one. [State-aware references](reading-state.md) support both messaging and state reads.

Pass a cancellation token to `Ask`. The token alone decides how long `Ask` waits. When the token fires, `Ask` throws `OperationCanceledException`. Without a token, Akka's `akka.actor.ask-timeout` decides. Its default is 5 seconds. When it ends the wait, `Ask` throws `AskTimeoutException`. The same rule holds for `GetStateAsync` and `GetPendingWorkAsync`, and for a workflow run ref's `Start`, `Signal` and `GetStatusAsync`. A wait that ends does not cancel the command: the entity can still decide it.

`Ask` infers its return type from `IReplies<TCommand, TReply>`. Tell-only commands have no interface and cannot be asked. `IEntityRef<TCommand>` does not implement `ICanTell`, so Akka.NET's unchecked Ask extension methods cannot bypass the contract.

Use `IReplies<TCommand, TReply>` as a marker on the case. Akka.Durable sends a case directly if it already is a command. Otherwise it looks for one public constructor or one public static factory on the command type. The member must take exactly the case type. A factory must return the command type. C# unions supply the constructor. F# discriminated unions supply the factory.

The host and `DeciderScenario.For` check the command assembly for askable cases. The error lists cases with a missing or ambiguous conversion. A trimmed build can check the types and interfaces it keeps. Each ask also checks its case when it first uses it.

A ref's identity is the entity type plus the entity ID. It doesn't change when the entity moves between processes or nodes. Messages always go through the shard region or local host, so a command sent while an entity is stopping is delivered to its next incarnation.

A ref is bound to the node that created it, so it isn't serializable. To refer to an entity inside a message, event or reminder, carry its `EntityId` and resolve it on the receiving side. Each entity type has its own command type, so the receiver knows which factory to use:

```csharp
[AkkaSerializable(Manifest = "audit-invoice-v1")]
public sealed record AuditInvoice([property: AkkaField(0)] EntityId Invoice) : IInvoiceProtocol;

// on the receiving side
var invoice = invoices.Get(audit.Invoice);   // invoices: IEntityRefs<InvoiceCommand>
```

Typed `IEntityRef<T>` fields in messages need generic formatter support in Akka.Serialization.V2, tracked in [akkadotnet/akka.net#8911](https://github.com/akkadotnet/akka.net/issues/8911).

---

Next: [Reading state](reading-state.md)
