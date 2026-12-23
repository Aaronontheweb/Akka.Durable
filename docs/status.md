# Status and direction

Part of the [Akka.Durable guide](../README.md#guide).

## Current state

Entities record effects with their events. A registration binds each effect type to a handler and can map success and give-up to a separate outcome type. The work runtime checks the delivery before it sends an outcome to `OnOutcome`. Retry settings come from the current registration.

TestKit checks effect registrations and step workflow payloads. See [Check for stored work breaks](version-break-checks.md).

The xUnit 2 compatibility project runs separately because it uses the VSTest adapter. The MSBuild target builds the project and runs its tests.

```sh
dotnet restore tests/Akka.Durable.TestKit.Xunit2.Tests
dotnet msbuild tests/Akka.Durable.TestKit.Xunit2.Tests/Akka.Durable.TestKit.Xunit2.Tests.csproj -t:VSTest -p:Configuration=Debug
```

## Entity work

An entity can ask another entity, start a workflow or send it a signal. Pending work survives a restart. Its delays use the reminder store. Use `GetPendingWorkAsync()` to group work by effect or destination. Observers report attempts, outcomes and stuck alerts. The runtime restores headers before each attempt.

Entities run locally or with Cluster Sharding. A caller can read, wait for, or watch state. The core package includes bounded Akka.Streams stages over entity and workflow references in the `Akka.Durable.Streams` namespace.

The Native AOT smoke checks command conversion, typed replies, effect dispatch, answer mapping, scalar values and step decisions.

```sh
dotnet publish tests/Akka.Durable.AotSmoke -c Release -r linux-x64 -p:PublishAot=true -o ./artifacts/aot-smoke
./artifacts/aot-smoke/Akka.Durable.AotSmoke
```

## Step workflows

A step workflow stores its current step as a record. Its rules decide signals, work answers and wakes. Use the run ref to see the current step, next wake and pending work. See [Step workflows](step-workflows.md).
