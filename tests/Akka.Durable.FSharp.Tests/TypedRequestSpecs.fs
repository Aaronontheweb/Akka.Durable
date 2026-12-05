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

type Command =
    | Issue of Request
and Request =
    { Amount: int }
    interface IReplies<Command, Reply> with
        member this.ToCommand() = Issue this

type Calculator =
    abstract Compute: int -> Task<int>

type Context = DecisionContext<int, Command, Event>
type Result = Decision<Command, Event>

type Continuations =
    static member Computed(_: int, result: int, request: Request, ctx: Context) : Result =
        ctx.Persist(Added result).Reply(request, Accepted result).ToDecision()

    static member Failed(_: int, request: Request, ctx: Context) : Result =
        ctx.None().Reply(request, Rejected "failed").ToDecision()

let private bind<'T when 'T :> Delegate> name =
    match typeof<Continuations>.GetMethod(name: string) with
    | null -> invalidOp $"Continuation {name} was not found."
    | method -> method.CreateDelegate<'T>()

let computed = bind<Func<int, int, Request, Context, Result>> "Computed"
let failed = bind<Func<int, Request, Context, Result>> "Failed"

let compute (request: Request) =
    Work<int, Command, Event>.Call((fun (service: Calculator) -> service.Compute(request.Amount)),
        Retry.Once, request, computed, failed)

// This signature only compiles if the command supplies the Ask reply type.
let inferAsk (entity: IEntityRef<Command>) (command: Request) : Task<Reply> =
    entity.Ask(command)

let definition =
    EntityDefinition<int, Command, Event>(
        EntityTypeName("fsharp"),
        (fun _ -> 0),
        (fun _ command ctx ->
            match command with
            | Issue c -> ctx.None().Then(compute c).ToDecision()),
        (fun state (Added value) -> state + value))

[<Fact>]
let ``record command converts to its native FSharp DU without reflection`` () =
    let command = { Amount = 3 }
    let contract = command :> IReplies<Command, Reply>
    Assert.Equal(Issue command, contract.ToCommand())

[<Fact>]
let ``request issues its work as data`` () =
    let command = { Amount = 3 }
    DeciderScenario.For(definition)
        .When(Issue command)
        .ThenNothingPersisted()
        .Call<Calculator>(fun service -> service.Compute(3) :> Task)
    |> ignore

[<Fact>]
let ``success outcome persists and replies with the declared FSharp DU`` () =
    let command = { Amount = 3 }
    DeciderScenario.For(definition)
        .WhenAnswered(compute command, 7)
        .ThenPersisted(Added 7)
        .ThenReplied(command, Accepted 7)
        .ThenState(fun state -> Assert.Equal(7, state))
    |> ignore

[<Fact>]
let ``failure outcome replies without persisting`` () =
    let command = { Amount = 3 }
    DeciderScenario.For(definition)
        .WhenWorkGaveUp(compute command)
        .ThenNothingPersisted()
        .ThenReplied(command, Rejected "failed")
    |> ignore
