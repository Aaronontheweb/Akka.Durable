# Status and direction

Part of the [Akka.Durable guide](../README.md#guide).

## Entity work

An entity uses synchronous `Decide` and `Evolve` functions. It can record a service call, an entity ask, or a workflow signal or start with its events. Named continuations decide answers. Pending work survives a restart. Its delays use the reminder store.

Use `GetPendingWorkAsync()` to see outstanding work by operation and continuation. An observer can see work attempts, outcomes, and stuck alerts. The runtime restores headers before each attempt.

Entities run locally or with Cluster Sharding. A caller can read, wait for, or watch state. Streams put bounded Akka.Streams stages over entity and workflow references.

The Native AOT smoke checks command conversion, typed replies, and construction of calls and asks.

```sh
dotnet publish tests/Akka.Durable.AotSmoke -c Release -r linux-x64 -p:PublishAot=true -o ./artifacts/aot-smoke
./artifacts/aot-smoke/Akka.Durable.AotSmoke
```

## Workflow direction

The current engine runs workflows defined with `WorkflowDefinition`. It has typed input and facts, reminders, retries and a final outcome. An entity can start a workflow by ID and deliver signals to it.

Durable await, child workflows and outcome continuations are planned for alpha.2. Temporary workflows are planned for alpha.3.
