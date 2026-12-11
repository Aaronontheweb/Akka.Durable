# Status and direction

Part of the [Akka.Durable guide](../README.md#guide).

## 0.2.0-alpha.8

Entities record effects with their events. A registration binds each effect type to a handler and can map success and give-up to a separate outcome type. The work runtime checks the delivery before it sends an outcome to `OnOutcome`. Retry settings come from the current registration.

TestKit checks effect and outcome types and can replay workflow paths. See [Check for stored work breaks](version-break-checks.md).

The xUnit 2 compatibility project runs separately because it uses the VSTest adapter. The MSBuild target builds the project and runs its tests.

```sh
dotnet restore tests/Akka.Durable.TestKit.Xunit2.Tests
dotnet msbuild tests/Akka.Durable.TestKit.Xunit2.Tests/Akka.Durable.TestKit.Xunit2.Tests.csproj -t:VSTest -p:Configuration=Debug
```

## Entity work

An entity can ask another entity, start a workflow or send it a signal. Pending work survives a restart. Its delays use the reminder store. Use `GetPendingWorkAsync()` to group work by effect or destination. Observers report attempts, outcomes and stuck alerts. The runtime restores headers before each attempt.

Entities run locally or with Cluster Sharding. A caller can read, wait for, or watch state. The core package includes bounded Akka.Streams stages over entity and workflow references in the `Akka.Durable.Streams` namespace.

The Native AOT smoke checks command conversion, typed replies, effect dispatch, answer mapping, enum arguments and workflow replay.

```sh
dotnet publish tests/Akka.Durable.AotSmoke -c Release -r linux-x64 -p:PublishAot=true -o ./artifacts/aot-smoke
./artifacts/aot-smoke/Akka.Durable.AotSmoke
```

## Durable await

A `Workflow<TInput, TSignal, TOutcome>` run replays its async method. A run can call services, ask entities, wait for signals and deadlines, and start and join children. A service call handle can wait again after a signal or deadline. A workflow can stop the call explicitly. An entity can map a run's result with `WorkflowEffect` in the definition constructor's `effects:` argument. Workflow call pins still use `[Durable("name")]`. A run status shows its pending step, next wake and committed answers.

F# workflows use `durable { }` and native F# records and discriminated unions. The SQLite checkout tests host and recover an F# workflow. See [Write a workflow in F#](workflows-in-fsharp.md).

The Streams workflow stages use the new run refs. `Notify` reports inbox delivery. `Until` and `Watch` use live run status.

Crash tests kill a writer process before and after a handle wait consumes a signal. A second process recovers the SQLite journal. The payment tests hold a decline while a charge starts and let a final report finish after a success arrives during retry backoff. A two-node cluster test moves a sharded run during a timed wait. A reader parks at an unknown step or answer kind. An operator can approve a changed step key for one parked run.

Alpha.3 uses a new workflow journal format. Drain alpha.2 runs before cutover and start alpha.3 runs with clean workflow storage. Alpha.6 reads plain call answers and pending retries from alpha.5. It parks runs with alpha.5's retired `CallSignal` or `CallDeadline` answers.
