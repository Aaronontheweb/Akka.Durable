module Akka.Durable.FSharp.Tests.TypedRequestSpecs

open System
open System.Threading
open System.Threading.Tasks
open Akka.Actor
open Akka.Durable
open Akka.Durable.FSharp.Tests.Protocol.CalculatorProtocol
open Akka.Durable.FSharp.Tests.Serialization
open Akka.Durable.TestKit
open Akka.Hosting
open Akka.Persistence.Hosting
open Akka.Serialization
open Microsoft.Extensions.DependencyInjection
open Microsoft.Extensions.Hosting
open Xunit

type Calculator =
    abstract Compute: int * CancellationToken -> Task<int>

type Notifier =
    abstract Send: int * CancellationToken -> Task

let decide state command (ctx: DecisionContext<State, Command, Event>) =
    match state, command with
    | Empty, AddAfterFirst _ -> ctx.Stash()
    | _, Add request -> ctx.Then(Work.Issue({ Request = request }))
    | _, AddAfterFirst request -> ctx.Then(Work.Issue({ Request = { Amount = request.DeferredAmount } }))
    | Empty, Clear -> ctx.Ignore()
    | Total _, Clear -> ctx.Persist(Cleared)
    | _, Check -> ctx.Unhandled()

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
    | Failed (request, reason) -> ctx.Reply(request, Rejected reason)

let definition =
    EntityDefinition<State, Command, Event, Outcome>(
        EntityTypeName("fsharp-calculator"), (fun _ -> Empty), decide, onOutcome, evolve,
        effects = (fun effects ->
            effects
                .Effect(
                    (fun (context: EffectContext) (service: Calculator) (effect: Compute) -> service.Compute(effect.Request.Amount, context.Token)),
                    answer = (fun effect result -> Computed (effect.Request, result)),
                    gaveUp = (fun effect failure -> Failed (effect.Request, failure.Reason)),
                    retry = Retry.Once)
                .Effect(fun (context: EffectContext) (service: Notifier) (effect: NotifyTotal) -> service.Send(effect.Total, context.Token))))


[<Fact>]
let ``the hosted FSharp entity serializes its requests, work, events and replies with V2`` () = task {
    let ct = TestContext.Current.CancellationToken
    let builder = Host.CreateApplicationBuilder()
    builder.Services.AddDurableEntities() |> ignore
    builder.Services.AddSingleton<Calculator>(
        { new Calculator with member _.Compute(amount, _) = Task.FromResult(amount * 2) }) |> ignore
    builder.Services.AddSingleton<Notifier>(
        { new Notifier with member _.Send(_, _) = Task.CompletedTask }) |> ignore
    builder.Services.AddAkka("fsharp-calculator", fun akka ->
        akka.WithInMemoryJournal()
            .WithDurableEntityReminders()
            .AddHocon("akka.actor.serialize-messages = on", HoconAddMode.Prepend)
            .WithCustomSerializer(Func<ExtendedActorSystem, SerializerDetails>(CalculatorSerializer.CreateSerializerDetails))
            .WithDurableEntity(definition) |> ignore) |> ignore

    use host = builder.Build()
    do! host.StartAsync(ct)
    let refs = host.Services.GetRequiredService<IDurableEntityRefs<Command, State, Event>>()
    let calculator = refs.Get(EntityId "calculator")
    let! initial = calculator.GetStateAsync(ct)
    Assert.Equal(Empty, initial.State)
    let! reply = calculator.Ask({ Amount = 3 }, ct)
    Assert.Equal(Accepted 6, reply)
    let! state = calculator.GetStateAsync(ct)
    Assert.Equal(Total 6, state.State)

    let codecs = host.Services.GetRequiredService<ActorSystem>().Serialization
    for value in [Checked None; Checked (Some (Ok { Amount = 6 })); Checked (Some (Error "failed"))] do
        let serializer = Assert.IsType<CalculatorSerializer>(codecs.FindSerializerFor(value))
        let manifest = Serialization.ManifestFor(serializer, value)
        let recovered = codecs.Deserialize(serializer.ToBinary(value), serializer.Identifier, manifest)
        Assert.Equal(value, Assert.IsType<CheckResult>(recovered))

    do! host.StopAsync(ct)
}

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
let ``an outcome can fail the ask without a request value`` () =
    let failDefinition =
        EntityDefinition<State, Command, Event, Outcome>(
            EntityTypeName "fsharp-fail", definition.InitialState, definition.Decide,
            (fun _ _ ctx -> ctx.None().Fail("calculation failed")),
            definition.Evolve,
            effects = (fun effects ->
                effects.Effect(
                    (fun (context: EffectContext) (service: Calculator) (effect: Compute) -> service.Compute(effect.Request.Amount, context.Token)),
                    answer = (fun effect result -> Computed (effect.Request, result)),
                    gaveUp = (fun effect failure -> Failed (effect.Request, failure.Reason)),
                    retry = Retry.Once)))
    let scenario = DeciderScenario.For(failDefinition)
    let work = scenario.When(Add { Amount = 3 }).SingleEffect<Compute>()
    scenario.WhenWorkGaveUp(work).ThenFailed("calculation failed").ThenNothingPersisted() |> ignore

[<Fact>]
let ``clear removes a total and ignores an empty state`` () =
    DeciderScenario.For(definition).Given(Added 5).When(Clear)
        .ThenPersisted(Cleared).ThenState(fun state -> Assert.Equal(Empty, state))
    |> ignore
    DeciderScenario.For(definition).When(Clear).ThenIgnored()

[<Fact>]
let ``add after first is stashed until the first total`` () =
    let scenario = DeciderScenario.For(definition)
    let command = AddAfterFirst { DeferredAmount = 4 }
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
    let error = Assert.Throws<DurableTestException>(assertion)
    Assert.Contains("71", error.Message)
    Assert.Contains("82", error.Message)

[<Theory>]
[<InlineData("decide")>]
[<InlineData("onOutcome")>]
let ``the scenario finds missing effect registrations in FSharp functions`` origin =
    let incomplete =
        EntityDefinition<State, Command, Event, Outcome>(
            EntityTypeName("fsharp-calculator"), (fun _ -> Empty), decide, onOutcome, evolve,
            effects = (fun effects ->
                if origin = "decide" then
                    effects.Effect(fun (context: EffectContext) (_: Notifier) (_: NotifyTotal) -> Task.CompletedTask)
                else
                    effects.Effect(fun (context: EffectContext) (_: Calculator) (_: Compute) -> Task.CompletedTask)))
    let error = Assert.Throws<System.InvalidOperationException>(fun () -> DeciderScenario.For(incomplete) |> ignore)
    let expected = if origin = "decide" then "Compute" else "NotifyTotal"
    Assert.Contains("no effect handler", error.Message)
    Assert.Contains(expected, error.Message)

[<Fact>]
let ``registration rejects an inferred object effect parameter`` () =
    let error =
        Assert.Throws<System.InvalidOperationException>(fun () ->
            EntityDefinition<State, Command, Event, Outcome>(
                EntityTypeName("fsharp-calculator"), (fun _ -> Empty), decide, onOutcome, evolve,
                effects = (fun effects -> effects.Effect(fun (context: EffectContext) (_: Notifier) _ -> Task.CompletedTask)))
            |> ignore)
    Assert.Contains("Type the effect parameter", error.Message)

[<Theory>]
[<InlineData("positive amount", 3)>]
[<InlineData("negative amount", -3)>]
let ``an ask wraps the FSharp payload in its union case`` (_caseName: string) amount =
    let request = { Amount = amount }
    let target = definition.At(EntityId("calculator"))
    let stored = Assert.IsType<StoredAsk>(target.Ask(request).Inspect())
    Assert.Equal(Add request, Assert.IsAssignableFrom<Command>(stored.Command))

type AmbiguousCommand = First of SharedRequest | Second of SharedRequest
and SharedRequest =
    { Value: int }
    interface IReplies<AmbiguousCommand, int>

[<Fact>]
let ``scenario setup rejects two FSharp constructors for one ask payload`` () =
    let ambiguous =
        EntityDefinition<int, AmbiguousCommand, Event>(
            EntityTypeName("ambiguous"), (fun _ -> 0), (fun _ _ ctx -> ctx.Ignore()),
            (fun total _ -> total))
    let error =
        Assert.Throws<System.InvalidOperationException>(fun () -> DeciderScenario.For(ambiguous) |> ignore)
    Assert.Contains(typeof<SharedRequest>.Name, error.Message)
    Assert.Contains(typeof<AmbiguousCommand>.Name, error.Message)
    Assert.Contains("More than one conversion matches", error.Message)
