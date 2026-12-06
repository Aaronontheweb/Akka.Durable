# Status and direction

Part of the [Akka.Durable guide](../README.md#guide).

## Entity work

An entity uses synchronous `Decide` and `Evolve` functions. It can record a service call, an entity ask, or a workflow signal or start with its events. Named continuations decide answers. Pending work survives a restart. Its delays use the reminder store.

Use `GetPendingWorkAsync()` to see outstanding work by operation and continuation. An observer can see work attempts, outcomes, and stuck alerts. The runtime restores headers before each attempt.

Entities run locally or with Cluster Sharding. A caller can read, wait for, or watch state. Streams put bounded Akka.Streams stages over entity and workflow references.

The Native AOT smoke checks command conversion, typed replies, construction of calls and asks, and replay of a durable workflow call.

```sh
dotnet publish tests/Akka.Durable.AotSmoke -c Release -r linux-x64 -p:PublishAot=true -o ./artifacts/aot-smoke
./artifacts/aot-smoke/Akka.Durable.AotSmoke
```

## Durable await

The working tree adds `Workflow<TInput, TSignal, TOutcome>` for runs that replay an async method. A run can call services, ask entities, wait for signals and deadlines, and start and join children. An entity can receive a run's outcome in a named continuation. A run status shows its pending step, next wake and committed answers.

The Streams workflow stages use the new run refs. `Notify` reports inbox delivery. `Until` and `Watch` use live run status.

Crash tests kill a writer process and recover its SQLite journal in a second process. A two-node cluster test moves a sharded run during a timed wait.

The alpha.2 engine and its remaining tests are still present. Their retirement remains release work. Temporary workflows are planned for alpha.4.
