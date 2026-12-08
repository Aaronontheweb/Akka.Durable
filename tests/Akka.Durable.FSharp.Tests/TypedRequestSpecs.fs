module Akka.Durable.FSharp.Tests.TypedRequestSpecs

open System
open System.Threading.Tasks
open Akka.Durable
open Akka.Durable.TestKit
open Xunit

type Reply =
    | Accepted of int
    | Rejected of string

type Event = Added of int

type Command = interface end

type NativeCommand =
    | Issue of Request
and Request =
    { Amount: int }
    interface Command
    interface IReplies<Command, Reply> with
        member this.ToCommand() = this
    interface IReplies<NativeCommand, Reply> with
        member this.ToCommand() = Issue this

type Computed = { Request: Request; Value: int } with interface Command
type ComputeFailed = { Request: Request } with interface Command

type Calculator =
    abstract Compute: int -> Task<int>

type Context = DecisionContext<int, Command, Event>
type Result = Decision<Command, Event>

let compute (request: Request) = Work.Issue(request)

// This signature only compiles if the command supplies the Ask reply type.
let inferAsk (entity: IEntityRef<Command>) (command: Request) : Task<Reply> =
    entity.Ask(command :> IReplies<Command, Reply>)

let definition =
    EntityDefinition<int, Command, Event>(
        EntityTypeName("fsharp"),
        (fun _ -> 0),
        (fun _ command ctx ->
            match command with
            | :? Request as c -> ctx.Then(compute c).ToDecision()
            | :? Computed as c -> ctx.Persist(Added c.Value).Reply(c.Request :> IReplies<Command, Reply>, Accepted c.Value).ToDecision()
            | :? ComputeFailed as c -> ctx.None().Reply(c.Request :> IReplies<Command, Reply>, Rejected "failed").ToDecision()
            | _ -> Decision<Command, Event>(ctx.Unhandled())),
        (fun state (Added value) -> state + value))
        .Effect(
            Func<Calculator, Request, Task<int>>(fun service request -> service.Compute(request.Amount)),
            Func<Request, int, WorkAnswer, Computed>(fun request result _ -> { Request = request; Value = result }),
            Func<Request, WorkGaveUp, ComputeFailed>(fun request _ -> { Request = request }),
            Retry.Once)

[<Fact>]
let ``record command converts to its native FSharp DU without reflection`` () =
    let command = { Amount = 3 }
    let contract = command :> IReplies<NativeCommand, Reply>
    Assert.Equal(Issue command, contract.ToCommand())

[<Fact>]
let ``request issues its work as data`` () =
    let command = { Amount = 3 }
    DeciderScenario.For(definition)
        .When(command)
        .ThenNothingPersisted()
        .Issue(command)
    |> ignore

[<Fact>]
let ``success outcome persists and replies with the declared FSharp DU`` () =
    let command = { Amount = 3 }
    DeciderScenario.For(definition)
        .WhenAnswered(compute command, 7)
        .ThenPersisted(Added 7)
        .ThenReplied(command :> IReplies<Command, Reply>, Accepted 7)
        .ThenState(fun state -> Assert.Equal(7, state))
    |> ignore

[<Fact>]
let ``failure outcome replies without persisting`` () =
    let command = { Amount = 3 }
    DeciderScenario.For(definition)
        .WhenWorkGaveUp(compute command)
        .ThenNothingPersisted()
        .ThenReplied(command :> IReplies<Command, Reply>, Rejected "failed")
    |> ignore
