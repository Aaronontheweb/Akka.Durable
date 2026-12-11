# Write an entity with effects in F#

Part of the [Akka.Durable guide](../README.md#guide).

Use discriminated unions for commands, events and outcomes. This entity keeps a total. When it gets an `Add` request, it asks a calculator for a value. The outcome adds that value to the total and replies.

Put the marker interface on the payload record. In F#, write `interface IReplies<Command, Reply>` on its own line. Give each askable case its own payload type so the library can find one union case for the request.

Register the effect in the definition constructor. Pass a lambda with the named argument `effects =`. Type the service and effect parameters. F# then infers the answer and give-up mapper parameters.

```fsharp
open System.Threading
open System.Threading.Tasks
open Akka.Durable
open Akka.Serialization.V2

type Reply = Accepted of int | Rejected of WorkGiveUpReason

type Command = Add of Request | Check
and Request =
    { Amount: int }
    interface IReplies<Command, Reply>

type Event = Added of int
type Outcome = Computed of Request * int | Failed of Request * WorkGiveUpReason

[<AkkaSerializable(Manifest = "calculator-compute-v1")>]
type Compute = { Request: Request }

type Calculator =
    abstract Compute: int * string * CancellationToken -> Task<int>

let decide _ command (ctx: DecisionContext<int, Command, Event>) =
    match command with
    | Add request -> ctx.Then(Work.Issue({ Request = request }))
    | Check -> ctx.Ignore()

let onOutcome total outcome (ctx: DecisionContext<int, Command, Event>) =
    match outcome with
    | Computed (request, value) ->
        ctx.Persist(Added value).Reply(request, Accepted (total + value))
    | Failed (request, reason) -> ctx.Reply(request, Rejected reason)

let definition =
    EntityDefinition<int, Command, Event, Outcome>(
        EntityTypeName("calculator"), (fun _ -> 0), decide, onOutcome,
        (fun total (Added value) -> total + value),
        effects = (fun effects ->
            effects.Effect(
                (fun (service: Calculator) (effect: Compute) ->
                    service.Compute(effect.Request.Amount, Durable.Delivery.Id, Durable.Token)),
                answer = (fun effect result -> Computed (effect.Request, result)),
                gaveUp = (fun effect failure -> Failed (effect.Request, failure.Reason)),
                retry = Retry.Once)))
```

Return the decision from `ctx` directly. Use `ctx.Ignore()` to acknowledge a command or outcome without a change. Use `ctx.Stash()` to defer it until a decision calls `UnstashAll()`. Use `ctx.Unhandled()` for a command the entity does not handle.

Use `Durable.Delivery.Id` as the idempotency key when you call the service. The key stays the same when the effect runs again.

The journal stores effect records, just as it stores events. Give each effect record a manifest. Configure an Akka serializer for your F# commands, replies, events and effects. For example, use `System.Text.Json` with `JsonFSharpConverter` from `FSharp.SystemTextJson` and register the serializer with `WithCustomSerializer`. The `AkkaSerializable` attribute supplies the name for validation. Pass `requireExplicitNames = false` to allow names based on the CLR type.

The host and `DeciderScenario.For` check askable cases in the command assembly. They also scan direct calls to `Work.Issue` for missing handlers. When the scan cannot find the effect type, the entity checks the actual value before it writes the effect.

Install `Aaron.Akka.Durable.TestKit` in your test project. Find the issued effect by type and pass a result to its answer mapper.

```fsharp
open Akka.Durable.TestKit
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
        .ThenState(fun total -> Assert.Equal(12, total))
    |> ignore
```
