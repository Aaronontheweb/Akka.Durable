# Write an entity with effects in F#

Part of the [Akka.Durable guide](../README.md#guide).

Use discriminated unions for commands, events and outcomes. This entity keeps a total. When it gets an `Add` request, it asks a calculator for a value. The outcome adds that value to the total and replies.

Put the marker interface on the payload record. In F#, write `interface IReplies<Command, Reply>` on its own line. Give each askable case its own payload type so the library can find one union case for the request.

Register the effect in the definition constructor. Pass a lambda with the named argument `effects =`. Type the service and effect parameters. F# then infers the answer and give-up mapper parameters.

```fsharp
module CalculatorEntity

open System
open System.Collections.Immutable
open System.Reflection
open System.Text.Json
open System.Text.Json.Serialization
open System.Threading
open System.Threading.Tasks
open Akka.Actor
open Akka.Durable
open Akka.Hosting
open Akka.Persistence.Hosting
open Akka.Serialization
open Akka.Serialization.V2
open Microsoft.Extensions.DependencyInjection
open Microsoft.Extensions.Hosting

[<AkkaSerializable(Manifest = "calculator-reply-v1")>]
type Reply = Accepted of int | Rejected of WorkGiveUpReason

[<AkkaSerializable(Manifest = "calculator-command-v1")>]
type Command = Add of Request | Check
and [<AkkaSerializable(Manifest = "calculator-request-v1")>] Request =
    { Amount: int }
    interface IReplies<Command, Reply>

[<AkkaSerializable(Manifest = "calculator-state-v1")>]
type State = { Total: int }

[<AkkaSerializable(Manifest = "calculator-event-v1")>]
type Event = Added of int
type Outcome = Computed of Request * int | Failed of Request * WorkGiveUpReason

[<AkkaSerializable(Manifest = "calculator-compute-v1")>]
type Compute = { Request: Request }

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
                (fun (service: Calculator) (effect: Compute) ->
                    service.Compute(effect.Request.Amount, Durable.Delivery.Id, Durable.Token)),
                answer = (fun effect result -> Computed (effect.Request, result)),
                gaveUp = (fun effect failure -> Failed (effect.Request, failure.Reason)),
                retry = Retry.Once)))

type private CalculatorSerializer(system: ExtendedActorSystem, payloads: Type array) =
    inherit SerializerWithStringManifest(system)

    let options = JsonSerializerOptions()
    do options.Converters.Add(JsonFSharpConverter())

    let manifests =
        payloads |> Seq.map (fun payload ->
            let attribute = nonNull (payload.GetCustomAttribute<AkkaSerializableAttribute>())
            payload, nonNull attribute.Manifest) |> dict
    let typesByManifest = manifests |> Seq.map (fun entry -> entry.Value, entry.Key) |> dict
    let payloadType (value: obj) = payloads |> Array.find (fun payload -> payload.IsInstanceOfType(value))

    override _.Identifier = 23002
    override _.Manifest(value) = manifests[payloadType value]
    override _.ToBinary(value) = JsonSerializer.SerializeToUtf8Bytes(value, payloadType value, options)
    override _.FromBinary(bytes: byte array, manifest: string) =
        JsonSerializer.Deserialize(bytes, typesByManifest[manifest], options)

let createHost (calculator: Calculator) =
    let builder = Host.CreateApplicationBuilder()
    let payloads = [| typeof<State>; typeof<Command>; typeof<Request>; typeof<Reply>; typeof<Event>; typeof<Compute> |]
    builder.Services.AddDurableEntities() |> ignore
    builder.Services.AddSingleton<Calculator>(calculator) |> ignore
    builder.Services.AddAkka("calculator", fun akka ->
        akka.WithInMemoryJournal()
            .WithDurableEntityReminders()
            .WithCustomSerializer(Func<ExtendedActorSystem, SerializerDetails>(fun system ->
                SerializerDetails.Create("calculator-json", CalculatorSerializer(system, payloads),
                    ImmutableHashSet.CreateRange(payloads))))
            .WithDurableEntity(definition) |> ignore) |> ignore
    builder.Build()
```

Return the decision from `ctx` directly. Use `ctx.Ignore()` to acknowledge a command or outcome without a change. Use `ctx.Stash()` to defer it until a decision calls `UnstashAll()`. Use `ctx.Unhandled()` for a command the entity does not handle.

Use `Durable.Delivery.Id` as the idempotency key when you call the service. The key stays the same when the effect runs again.

The journal stores effect records and events. Add `FSharp.SystemTextJson` for the union converter, `Microsoft.Extensions.Hosting` for the host and `Akka.Persistence.Hosting` for the journal. The serializer looks up each manifest from its attribute. It uses the binding list to find the union type of a case and reads only the types in that list. Start the host before resolving an entity ref.

The host and `DeciderScenario.For` check askable cases in the command assembly. They also scan direct calls to `Work.Issue` for missing handlers. When the scan cannot find the effect type, the entity checks the actual value before it writes the effect.

Install `Aaron.Akka.Durable.TestKit` in your test project. Find the issued effect by type and pass a result to its answer mapper.

```fsharp
open Akka.Durable.TestKit
open CalculatorEntity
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
