# Write an entity with effects in F#

Part of the [Akka.Durable guide](../README.md#guide).

Use discriminated unions for commands, events and outcomes. This entity keeps a total. When it gets an `Add` request, it asks a calculator for a value. The outcome adds that value to the total and replies.

Put the marker interface on the payload record. In F#, write `interface IReplies<Command, Reply>` on its own line. Give each askable case its own payload type so the library can find one union case for the request.

Register the effect in the definition constructor. Pass a lambda with the named argument `effects =`. Type the service and effect parameters. F# then infers the answer and give-up mapper parameters.

Put the protocol in a separate F# class library called `CalculatorProtocol`. Reference `Aaron.Akka.Durable` from it.

```fsharp
module CalculatorProtocol

open Akka.Durable
open Akka.Serialization.V2

type ICalculatorPayload = interface end

[<AkkaSerializable(Manifest = "calculator-reply-v1")>]
type Reply =
    | Accepted of int
    | Rejected of WorkGiveUpReason
    interface ICalculatorPayload

[<AkkaSerializable(Manifest = "calculator-command-v1")>]
type Command =
    | Add of Request
    | Check
    interface ICalculatorPayload
and [<AkkaSerializable>] Request =
    { [<AkkaField(1)>] Amount: int }
    interface IReplies<Command, Reply>

[<AkkaSerializable(Manifest = "calculator-state-v1")>]
type State =
    { [<AkkaField(1)>] Total: int }
    interface ICalculatorPayload

[<AkkaSerializable(Manifest = "calculator-event-v1")>]
type Event =
    | Added of int
    interface ICalculatorPayload

type Outcome = Computed of Request * int | Failed of Request * WorkGiveUpReason

[<AkkaSerializable(Manifest = "calculator-compute-v1")>]
type Compute =
    { [<AkkaField(1)>] Request: Request }
    interface ICalculatorPayload
```

Create a C# bridge project. The generator in `Akka.Serialization.V2` reads the types from the F# assembly. Set `AkkaVersion` to the Akka.NET version that `Aaron.Akka.Durable` depends on. NuGet lists it under the package's dependencies.

```xml
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <TargetFramework>net11.0</TargetFramework>
  </PropertyGroup>
  <ItemGroup>
    <ProjectReference Include="../CalculatorProtocol/CalculatorProtocol.fsproj" />
    <PackageReference Include="Akka.Serialization.V2" Version="$(AkkaVersion)" />
  </ItemGroup>
</Project>
```

```csharp
using Akka.Serialization.V2;
using static CalculatorProtocol;

[AkkaSerializer<ICalculatorPayload>("calculator", 23002)]
public sealed partial class CalculatorSerializer : AkkaSerializer;
```

Reference the bridge from the F# application. Register the generated factory when you configure the host.

```fsharp
module CalculatorEntity

open System
open System.Threading
open System.Threading.Tasks
open Akka.Actor
open Akka.Durable
open Akka.Hosting
open Akka.Persistence.Hosting
open Akka.Serialization
open Microsoft.Extensions.DependencyInjection
open Microsoft.Extensions.Hosting
open CalculatorProtocol

type Calculator =
    abstract Compute: int * string * CancellationToken -> Task<int>

let decide _ command (ctx: DecisionContext<State, Command, Event>) =
    match command with
    | Add request -> ctx.Then(Work.Issue({ Request = request }))
    | Check -> ctx.Ignore()

let onOutcome state outcome (ctx: DecisionContext<State, Command, Event>) =
    match outcome with
    | Computed (request, value) ->
        ctx.Persist(Added value).Reply(request, Accepted (state.Total + value))
    | Failed (request, reason) -> ctx.Reply(request, Rejected reason)

let definition =
    EntityDefinition<State, Command, Event, Outcome>(
        EntityTypeName("calculator"), (fun _ -> { Total = 0 }), decide, onOutcome,
        (fun state (Added value) -> { Total = state.Total + value }),
        effects = (fun effects ->
            effects.Effect(
                (fun (context: EffectContext) (service: Calculator) (effect: Compute) ->
                    service.Compute(effect.Request.Amount, context.Delivery.Id, context.Token)),
                answer = (fun effect result -> Computed (effect.Request, result)),
                gaveUp = (fun effect failure -> Failed (effect.Request, failure.Reason)),
                retry = Retry.Once)))

let createHost (calculator: Calculator) =
    let builder = Host.CreateApplicationBuilder()
    builder.Services.AddDurableEntities() |> ignore
    builder.Services.AddSingleton<Calculator>(calculator) |> ignore
    builder.Services.AddAkka("calculator", fun akka ->
        akka.WithInMemoryJournal()
            .WithDurableEntityReminders()
            .WithCustomSerializer(Func<ExtendedActorSystem, SerializerDetails>(CalculatorSerializer.CreateSerializerDetails))
            .WithDurableEntity(definition) |> ignore) |> ignore
    builder.Build()
```

Return the decision from `ctx` directly. Use `ctx.Ignore()` to acknowledge a command or outcome without a change. Use `ctx.Stash()` to defer it until a decision calls `UnstashAll()`. Use `ctx.Unhandled()` for a command the entity does not handle.

Use `context.Delivery.Id` as the idempotency key when you call the service. The key stays the same when the effect runs again.

Every handler takes the attempt's `EffectContext` first, then the service and the effect. Pass `context.Token` to the service, so that an attempt stops when it runs past its time-out.

A handler with no result can have two shapes: with a service, or with only the context and the effect. F# then cannot infer the types of its `gaveUp`, `guard` and `notAfter` lambdas. Annotate them:

```fsharp
effects.Effect(
    (fun (context: EffectContext) (notifier: Notifier) (effect: NotifyTotal) -> notifier.Send(effect.Total, context.Token)),
    gaveUp = (fun (effect: NotifyTotal) (failure: WorkGaveUp) -> NotifyFailed failure.Reason),
    retry = Retry.Once)
```

A handler that returns a result does not need the annotations.

The journal stores effect records and events. Add `Microsoft.Extensions.Hosting` for the host and `Akka.Persistence.Hosting` for the journal. Start the host before resolving an entity ref.

V2 supports public reference and struct unions, including recursive unions. Records and unions can nest. Supported field types include `option`, `voption`, `Result`, `unit`, tuples, lists, sets and maps. Union case names and field positions are part of the stored format. Keep both stable and append new case fields at the end. Keep each numbered record field at its original index. See [Serializing F# types](https://github.com/akkadotnet/akka.net/blob/dev/docs/articles/serialization/fsharp.md).

The host and `DeciderScenario.For` check askable cases in the command assembly. They also scan direct calls to `Work.Issue` for missing handlers. When the scan cannot find the effect type, the entity checks the actual value before it writes the effect.

Install `Aaron.Akka.Durable.TestKit` in your test project. Find the issued effect by type and pass a result to its answer mapper.

```fsharp
open Akka.Durable.TestKit
open CalculatorEntity
open CalculatorProtocol
open Xunit

[<Fact>]
let ``adding a value updates the total`` () =
    let request = { Amount = 3 }
    let scenario = DeciderScenario.For(definition)
    let work = scenario.When(Add request).SingleEffect<Compute>()

    scenario.Given(Added 5)
        .WhenAnswered(work, 7)
        .ThenPersisted(Added 7)
        .ThenReplied(request, Accepted 12)
        .ThenState(fun state -> Assert.Equal(12, state.Total))
    |> ignore
```
