# Write an entity with effects in F#

Part of the [Akka.Durable guide](../README.md#guide).

Install `Aaron.Akka.Durable.FSharp` and open `Akka.Durable.FSharp` for the decision helpers. Use discriminated unions for commands, events, state and outcomes. Callers send commands. Effect registrations map service answers and give-ups to outcomes.

This entity keeps a total. An `Add` command asks a calculator for a value. An `AddAfterFirst` command waits until the first value arrives. After each successful calculation, a notifier receives the new total.

```fsharp
open System.Threading
open System.Threading.Tasks
open Akka.Durable
open Akka.Durable.FSharp
open Akka.Serialization.V2

type Reply =
    | Accepted of int
    | Rejected of WorkGiveUpReason

type Command =
    | Add of Request
    | AddAfterFirst of Request
    | Clear
    | Check
and Request =
    { Amount: int }
    interface IReplies<Command, Reply> with
        member this.ToCommand() = Add this

type Event = Added of int | Cleared
type State = Empty | Total of int
type Outcome = Computed of Request * int | Failed of Request * WorkGiveUpReason

[<AkkaSerializable(Manifest = "calculator-compute-v1")>]
type Compute = { Request: Request }

[<AkkaSerializable(Manifest = "calculator-notify-v1")>]
type NotifyTotal = { Total: int }

type Calculator =
    abstract Compute: amount: int * deliveryId: string * cancellationToken: CancellationToken -> Task<int>

type Notifier =
    abstract Send: int * CancellationToken -> Task

let decide state command (ctx: DecisionContext<State, Command, Event>) =
    match state, command with
    | Empty, AddAfterFirst _ -> stash ctx
    | _, (Add request | AddAfterFirst request) -> ctx.Then(Work.Issue({ Request = request })) |> handled
    | Empty, Clear -> ignored ctx
    | Total _, Clear -> ctx.Persist(Cleared) |> handled
    | _, Check -> unhandled ctx

let evolve state event =
    match event with
    | Added value ->
        match state with
        | Empty -> Total value
        | Total total -> Total (total + value)
    | Cleared -> Empty

let onOutcome state outcome (ctx: DecisionContext<State, Command, Event>) =
    match outcome with
    | Computed (request, value) ->
        let added = Added value
        let total = match evolve state added with Total total -> total | Empty -> 0
        ctx.Persist(added)
            .Then(Work.Issue({ Total = total }))
            .Reply(request, Accepted value)
            .UnstashAll()
        |> handled
    | Failed (request, reason) -> ctx.Reply(request, Rejected reason) |> handled

let definition =
    EntityDefinition<State, Command, Event, Outcome>(
        EntityTypeName("fsharp-calculator"), (fun _ -> Empty), decide, onOutcome, evolve)
        .Effect(
            (fun (service: Calculator) (effect: Compute) ->
                service.Compute(effect.Request.Amount, Durable.Delivery.Id, Durable.Token)),
            answer = (fun effect result -> Computed (effect.Request, result)),
            gaveUp = (fun effect failure -> Failed (effect.Request, failure.Reason)),
            retry = Retry.Once)
        .Effect(fun (service: Notifier) (effect: NotifyTotal) -> service.Send(effect.Total, Durable.Token))
```

Use `handled` to finish a decision that has events or actions. Use `ignored ctx` to acknowledge a command or outcome without a change. Use `stash ctx` to defer it until the entity calls `UnstashAll()`. Use `unhandled ctx` for a command the entity does not handle.

Use `Durable.Delivery.Id` as the idempotency key when you call the service. The key stays the same when the effect runs again.

The journal stores effect records, just as it stores events. Give each effect record a manifest. The F# package supplies decision helpers for entities. For an F# entity today, implement or configure an Akka serializer for your state, commands, events, replies and effects. For example, bind these types to a serializer that uses `System.Text.Json` with `JsonFSharpConverter` from `FSharp.SystemTextJson`. Register it with `WithCustomSerializer`. The `AkkaSerializable` attribute supplies the name check. It does not register the serializer. Pass `requireExplicitNames = false` to opt out of this check.

The host and `DeciderScenario.For` scan compiled calls to `Work.Issue`. They find concrete effect types in direct calls, including calls from named F# functions. The scan cannot always follow a function chosen at run time or identify the type behind `Work.Issue<obj>`. In either case, `When` and `WhenAnswered` check the actual effect type. The hosted entity fails the command or outcome before it writes the effect.

Install `Aaron.Akka.Durable.TestKit` in your test project. It works with any test framework. A test can find the issued effect by type and pass a result to its answer mapper.

```fsharp
open Akka.Durable.TestKit
open Xunit

[<Fact>]
let ``adding a value updates the total and notifies`` () =
    let request = { Amount = 3 }
    let scenario = DeciderScenario.For(definition)
    let work = scenario.When(Add request).SingleEffect<Compute>()

    scenario.Given(Added 5)
        .WhenAnswered(work, 7)
        .ThenPersisted(Added 7)
        .ThenReplied(request, Accepted 7)
        .Issue({ Total = 12 })
        .ThenState(fun state -> Assert.Equal(Total 12, state))
    |> ignore
```
