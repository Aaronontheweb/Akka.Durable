# Hosting

Part of the [Akka.Durable guide](../README.md#guide).

Register entity refs and the services your entity calls with DI. Host each entity type locally or in a shard region.

```csharp
var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddDurableEntities();
builder.Services.AddScoped<IRecipientDirectory, RecipientDirectory>();

builder.Services.AddAkka("billing", (akka, sp) =>
{
    // Configure an Akka.Persistence journal / snapshot store and Akka.Reminders here.

    akka.WithCustomSerializer(InvoiceSerializer.CreateSerializerDetails);
    akka.WithDurableEntity(Invoice.Definition);
    // or, in a cluster:
    // akka.WithDurableEntity(Invoice.Definition, new ShardedHosting { Role = "billing" });
});

using var host = builder.Build();
await host.StartAsync();
```

The same `WithDurableEntity` call hosts definitions with an outcome type. Register serializers for the state, command, event and effect records that cross a storage or network boundary. The runtime passes mapped outcomes to `OnOutcome` in memory.

Add `akka.WithStepWorkflow(CardPaymentWorkflow.Definition)` to the Akka registration to host a step workflow. Register its payload serializer with `WithCustomSerializer`. See [Step workflows](step-workflows.md#host-and-start).

This starts the infrastructure for the entity type. Individual invoices are created or recovered on their first message, as shown in [Sending commands](sending-commands.md). In a console application, call `await host.StopAsync()` when finished; a web application uses its normal host lifetime.

Without `ShardedHosting` the entity type runs in a local host actor in this process. `ShardedHosting` holds the sharding settings an application chooses: the role, where sharding stores its state, and remember-entities. It has no stop message and no idle timeout, because Akka.Durable sets both. In both modes, `.Stop()` uses sharding's `Passivate` protocol, so an entity that stops itself isn't restarted when remember-entities is enabled. Don't run the same entity type in local mode on more than one node against the same journal.

Use `WithDurableEntityReminders` to configure the reminder scheduler in this process. It supplies the resolver for local durable entities and accepts the same storage and settings as `WithLocalReminders`. If you configure Akka.Reminders directly, you can still pass `WithResolver(sys => new DurableEntityReminderResolver(sys))`.

Configure Akka.Reminders for entities that issue work or set timers. An entity keeps one reminder, `durable-work-wake`, while work is pending. This reminder wakes the entity after a crash or passivation. If the reminder cannot be stored when a decision first issues work, the command fails before the journal write. See [Work and outcomes](work-and-continuations.md).

An Akka.Reminders SQL store needs the `retry_policy` column for new one-off timers. With `AutoInitialize = true`, the store adds the column. Otherwise, run the Akka.Reminders script for your database before you deploy. A custom store must support `IReminderRetryPolicyStorage` and preserve the policy.

Upgrade every node that can host the reminder scheduler before you write timers with the new policy. Do not roll back to an older scheduler while timers with the new policy exist. Timers already stored keep their configured attempt limit.

In both modes an entity is passivated after `EntityOptions.PassivateIdleAfter` (default 2 minutes) without messages, and its next message reactivates it from the journal; set it to `TimeSpan.Zero` to disable. It is the only setting for idle passivation in both modes. Sharding does not passivate idle entities while remember-entities is on.

In sharded mode, entity IDs are spread across `EntityOptions.NumberOfShards` shards (default 100). It's on the entity definition so every node uses the same value; changing it after deployment moves entities to different shards and needs a full cluster restart. Local hosting ignores it.

---

Next: [Sending commands](sending-commands.md)
