module Akka.Durable.FSharp.Tests.TypedRequestSpecs

open System.Threading
open System.Threading.Tasks
open Akka.Durable
open Akka.Durable.FSharp
open Akka.Durable.TestKit
open Akka.Serialization.V2
open Xunit
open Xunit.Sdk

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
    abstract Compute: int * CancellationToken -> Task<int>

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
            (fun (service: Calculator) (effect: Compute) -> service.Compute(effect.Request.Amount, Durable.Token)),
            answer = (fun effect result -> Computed (effect.Request, result)),
            gaveUp = (fun effect failure -> Failed (effect.Request, failure.Reason)),
            retry = Retry.Once)
        .Effect(fun (service: Notifier) (effect: NotifyTotal) -> service.Send(effect.Total, Durable.Token))

[<Theory>]
[<InlineData("positive amount", 3)>]
[<InlineData("negative amount", -3)>]
let ``add issues a calculation and waits for its result`` (_caseName: string) amount =
    let request = { Amount = amount }
    DeciderScenario.For(definition).When(Add request).ThenNothingPersisted().Issue({ Request = request })
    |> ignore

[<Theory>]
[<InlineData("increases the total", 7, 12)>]
[<InlineData("decreases the total", -7, -2)>]
let ``a calculation result updates the total and replies`` (_caseName: string) result expected =
    let request = { Amount = 3 }
    let scenario = DeciderScenario.For(definition)
    let work = scenario.When(Add request).SingleEffect<Compute>()
    scenario
        .Given(Added 5)
        .WhenAnswered(work, result)
        .ThenPersisted(Added result)
        .ThenReplied(request, Accepted result)
        .Issue({ Total = expected })
        .ThenState(fun state -> Assert.Equal(Total expected, state))
    |> ignore

[<Theory>]
[<InlineData("retries exhausted", WorkGiveUpReason.RetriesExhausted)>]
[<InlineData("deadline expired", WorkGiveUpReason.DeadlineExpired)>]
let ``giving up replies with the reason and keeps the total`` (_caseName: string) reason =
    let request = { Amount = 3 }
    DeciderScenario.For(definition)
        .Given(Added 5)
        .WhenWorkGaveUp(Work.Issue({ Request = request }), reason)
        .ThenNothingPersisted()
        .ThenReplied(request, Rejected reason)
        .ThenState(fun state -> Assert.Equal(Total 5, state))
    |> ignore

[<Fact>]
let ``clear removes a total and ignores an empty state`` () =
    DeciderScenario.For(definition).Given(Added 5).When(Clear)
        .ThenPersisted(Cleared).ThenState(fun state -> Assert.Equal(Empty, state))
    |> ignore
    DeciderScenario.For(definition).When(Clear).ThenIgnored()

[<Fact>]
let ``add after first is stashed until the first total`` () =
    let scenario = DeciderScenario.For(definition)
    let command = AddAfterFirst { Amount = 4 }
    scenario.When(command).ThenStashed()
    scenario.Given(Added 2).When(command).Issue({ Request = { Amount = 4 } }) |> ignore

[<Fact>]
let ``check is unhandled`` () =
    DeciderScenario.For(definition).When(Check).ThenUnhandled()

[<Theory>]
[<InlineData("reply union")>]
[<InlineData("event union")>]
[<InlineData("effect record")>]
let ``assertions show the values in FSharp records and unions`` kind =
    let request = { Amount = 3 }
    let scenario = DeciderScenario.For(definition)
    let result = scenario.WhenAnswered(scenario.When(Add request).SingleEffect<Compute>(), 71)
    let assertion =
        match kind with
        | "reply union" -> fun () -> result.ThenReplied(request, Accepted 82) |> ignore
        | "event union" -> fun () -> result.ThenPersisted(Added 82) |> ignore
        | _ -> fun () -> result.Issue({ Total = 82 }) |> ignore
    let error = Assert.ThrowsAny<XunitException>(assertion)
    Assert.Contains("71", error.Message)
    Assert.Contains("82", error.Message)

[<Theory>]
[<InlineData("decide")>]
[<InlineData("onOutcome")>]
let ``the scenario finds missing effect registrations in FSharp functions`` origin =
    let incomplete =
        let baseDefinition =
            EntityDefinition<State, Command, Event, Outcome>(
                EntityTypeName("fsharp-calculator"), (fun _ -> Empty), decide, onOutcome, evolve)
        if origin = "decide" then
            baseDefinition.Effect(fun (_: Notifier) (_: NotifyTotal) -> Task.CompletedTask)
        else
            baseDefinition.Effect(fun (_: Calculator) (_: Compute) -> Task.CompletedTask)
    let error = Assert.Throws<System.InvalidOperationException>(fun () -> DeciderScenario.For(incomplete) |> ignore)
    let expected = if origin = "decide" then "Compute" else "NotifyTotal"
    Assert.Contains("no effect handler", error.Message)
    Assert.Contains(expected, error.Message)

[<Fact>]
let ``registration rejects an inferred object effect parameter`` () =
    let error =
        Assert.Throws<System.InvalidOperationException>(fun () ->
            definition.Effect(fun (_: Notifier) _ -> Task.CompletedTask) |> ignore)
    Assert.Contains("Type the effect parameter", error.Message)
