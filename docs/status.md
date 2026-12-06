# Status and direction

Part of the [Akka.Durable guide](../README.md#guide).

## Entity work

An entity uses synchronous `Decide` and `Evolve` functions. It can record a service call, an entity ask, or a workflow signal or start with its events. Named continuations decide answers. Pending work survives a restart. Its delays use the reminder store. The framework stores standalone enum arguments and continuation context. `StoredCall.BusinessArguments` shows the business values from work inspection.

Use `GetPendingWorkAsync()` to see outstanding work by operation and continuation. An observer can see work attempts, outcomes, and stuck alerts. The runtime restores headers before each attempt.

Entities run locally or with Cluster Sharding. A caller can read, wait for, or watch state. The core package includes bounded Akka.Streams stages over entity and workflow references in the `Akka.Durable.Streams` namespace.

The Native AOT smoke checks command conversion, typed replies, construction of calls and asks, enum arguments, and replay of plain and raced workflow calls.

```sh
dotnet publish tests/Akka.Durable.AotSmoke -c Release -r linux-x64 -p:PublishAot=true -o ./artifacts/aot-smoke
./artifacts/aot-smoke/Akka.Durable.AotSmoke
```

## Durable await

A `Workflow<TInput, TSignal, TOutcome>` run replays its async method. A run can call services, ask entities, wait for signals and deadlines, and start and join children. A service call can race a signal or deadline at the same step. An entity can receive a run's outcome in a named continuation. A run status shows its pending step, next wake and committed answers.

F# workflows use `durable { }` and native F# records and discriminated unions. The SQLite checkout tests host and recover an F# workflow. See [Write a workflow in F#](workflows-in-fsharp.md).

The Streams workflow stages use the new run refs. `Notify` reports inbox delivery. `Until` and `Watch` use live run status.

Crash tests kill a writer process before and after a race answer and recover its SQLite journal in a second process. A two-node cluster test moves a sharded run during a timed wait. A reader parks at an unknown step or answer kind. An operator can approve a changed step key for one parked run.

Alpha.3 uses a new workflow journal format. Drain alpha.2 runs before cutover and start alpha.3 runs with clean workflow storage. Alpha.5 can recover alpha.4 workflow journals.
