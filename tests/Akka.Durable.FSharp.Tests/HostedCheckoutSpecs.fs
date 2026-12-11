module Akka.Durable.FSharp.Tests.HostedCheckoutSpecs

#nowarn "44" // These tests exercise the durable-await compatibility API.

open System
open System.Collections.Concurrent
open System.IO
open System.Threading
open System.Threading.Tasks
open Akka.Actor
open Akka.Durable
open Akka.Durable.FSharp
open Akka.Hosting
open Akka.Persistence.Sql.Hosting
open Akka.Reminders
open LinqToDB
open Microsoft.Extensions.DependencyInjection
open Microsoft.Extensions.Hosting
open Xunit

type PlaceOrder = { Order: string; Total: int; Items: string list }

type ChargeRequest = { Reservation: string; Total: int; Note: string option }

type ChargeAnswer =
    | Charged of string
    | Declined of string
    | NeedsOperator of string

type CheckoutSignal =
    | Cancel of reason: string * by: string
    | RetryCharge
    | Abandon

type CheckoutOutcome =
    | OrderPlaced of charge: string
    | OrderFailed of reason: string
    | OrderCancelled of reason: string * by: string

type CheckoutService() =
    let calls = ConcurrentQueue<string>()
    let charges = ConcurrentQueue<ChargeRequest * WorkDelivery>()

    member val ChargeAnswer: int -> Task<ChargeAnswer> = fun _ -> Task.FromResult(Charged "card-17") with get, set
    member _.Calls = calls.ToArray()
    member _.Charges = charges.ToArray()

    member _.Reserve(input: PlaceOrder) =
        let items = String.concat "," input.Items
        calls.Enqueue($"reserve:{items}")
        Task.FromResult("reservation-17")

    member this.Charge(request: ChargeRequest, delivery: WorkDelivery, ct: CancellationToken) =
        ct.ThrowIfCancellationRequested()
        calls.Enqueue("charge")
        charges.Enqueue(request, delivery)
        this.ChargeAnswer charges.Count

    member _.Undo(reservation: string) : Task<unit> =
        calls.Enqueue($"undo:{reservation}")
        Task.FromResult(())

    member _.OpenTicket(order: string) : Task =
        calls.Enqueue($"ticket:{order}")
        Task.CompletedTask

    member _.ReopenTicket(order: string) : Task =
        calls.Enqueue($"reopen:{order}")
        Task.CompletedTask

type Checkout(provider: CheckoutService) =
    inherit FSharpWorkflow<PlaceOrder, CheckoutSignal, CheckoutOutcome>()

    static member Definition = Checkout.Define<Checkout>("fsharp-checkout")

    override _.Run(input, ctx: FSharpWorkflowContext<CheckoutSignal>) = durable {
        let! reservation = ctx.Call(fun () -> provider.Reserve(input))
        let request = { Reservation = reservation; Total = input.Total; Note = Some input.Order }
        let mutable outcome = None
        while outcome.IsNone do
            let! payment = ctx.Call((fun () -> provider.Charge(request, Durable.Delivery, Durable.Token)),
                Retry.Once, (fun failure -> NeedsOperator failure.Error))

            match payment with
            | Charged charge ->
                outcome <- Some (OrderPlaced charge)
            | Declined reason ->
                do! ctx.Call(fun () -> provider.Undo(reservation))
                outcome <- Some (OrderFailed reason)
            | NeedsOperator reason ->
                do! ctx.Call(fun () -> provider.OpenTicket(input.Order))
                let! signal = ctx.Wait()
                match signal with
                | RetryCharge -> ()
                | Abandon ->
                    do! ctx.Call(fun () -> provider.Undo(reservation))
                    outcome <- Some (OrderFailed reason)
                | Cancel (reason, by) ->
                    do! ctx.Call(fun () -> provider.Undo(reservation))
                    outcome <- Some (OrderCancelled(reason, by))

        return Option.get outcome
    }

type ApprovalSignal = Approve of string

type ApprovalOutcome =
    | Approved of string
    | Overdue

type Approval() =
    inherit FSharpWorkflow<string, ApprovalSignal, ApprovalOutcome>()

    static member Definition = Approval.Define<Approval>("fsharp-approval")

    override _.Run(_: string, ctx: FSharpWorkflowContext<ApprovalSignal>) = durable {
        let! now = ctx.Now
        let! answer = ctx.Wait(now.AddHours(1.))
        return
            match answer with
            | WaitResult.Signal (Approve by) -> Approved by
            | WaitResult.Deadline _ -> Overdue
    }

type Audit() =
    inherit FSharpWorkflow<string, ApprovalSignal, ApprovalOutcome>()

    static member Definition = Audit.Define<Audit>("fsharp-audit")

    override _.Run(input, ctx: FSharpWorkflowContext<ApprovalSignal>) = durable {
        let mutable approved = ""
        for label in [input; input + "-second"] do
            let child = ctx.Start(Approval.Definition, label)
            let! sent = child.Signal(Approve label)
            if sent <> WorkflowSignalStatus.Accepted && sent <> WorkflowSignalStatus.Duplicate then
                invalidOp $"Could not signal child {child.Id.Value}: {sent}"
            let! result = child
            match result with
            | Approved by -> approved <- by
            | Overdue -> invalidOp "The approval expired."
        let last = ctx.Start(Approval.Definition, approved)
        let! sent = last.Signal(Approve approved)
        if sent <> WorkflowSignalStatus.Accepted && sent <> WorkflowSignalStatus.Duplicate then
            invalidOp $"Could not signal child {last.Id.Value}: {sent}"
        let! now = ctx.Now
        let! selected = ctx.Wait(last, now.AddHours(1.))
        match selected with
        | ChildWaitResult.Child result -> return result
        | ChildWaitResult.Signal (Approve by) -> return Approved by
        | ChildWaitResult.Deadline _ -> return Overdue
    }

type ConfirmationWorkflow() =
    inherit FSharpWorkflow<string, ApprovalSignal, string>()

    static member Definition = ConfirmationWorkflow.Define<ConfirmationWorkflow>("fsharp-confirmation")

    override _.Run(input, ctx: FSharpWorkflowContext<ApprovalSignal>) = durable {
        return! durable {
            let! reply = ctx.Entity(Akka.Durable.CrashHost.CrashEntity.Definition.At(EntityId input))
                            .Ask(Akka.Durable.CrashHost.Confirm input)
            return reply.Value
        }
    }

let private order = { Order = "order-17"; Total = 40; Items = ["one"; "two"] }

type private Fixture() =
    let directory = Directory.CreateTempSubdirectory("durable-fsharp-checkout-")
    let database = Path.Combine(directory.FullName, "journal.db")
    let timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken)
    do timeout.CancelAfter(TimeSpan.FromSeconds(40.))

    member _.Token = timeout.Token

    member this.Start(provider: CheckoutService, ?extra: AkkaConfigurationBuilder -> unit, ?callPayloads: Type array) = task {
        let host =
            HostBuilder()
                .ConfigureServices(fun services ->
                    services.AddDurableEntities().AddSingleton(provider) |> ignore
                    services.AddAkka("fsharp-checkout", fun builder ->
                        builder.WithSqlPersistence(connectionString = $"Data Source={database}", providerName = ProviderName.SQLiteMS)
                            .WithLocalReminders(fun reminder ->
                                reminder.WithResolver(fun system -> DurableEntityReminderResolver(system)) |> ignore)
                            .WithFSharpWorkflow(Checkout.Definition, callPayloads =
                                defaultArg callPayloads [|typeof<ChargeRequest>; typeof<ChargeAnswer>|])
                        |> ignore
                        extra |> Option.iter (fun configure -> configure builder))
                    |> ignore)
                .Build()
        try
            do! host.StartAsync(this.Token)
            return host
        with error ->
            host.Dispose()
            return raise error
    }

    interface IDisposable with
        member _.Dispose() =
            timeout.Dispose()
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools()
            directory.Delete(true)

let private system (host: IHost) = host.Services.GetRequiredService<ActorSystem>()
let private checkout host = Checkout.Definition.Ref(system host, WorkflowId order.Order)

[<Fact>]
let ``the FSharp definition factory retains its compiler inlining guard`` () =
    let factory = nonNull (typeof<FSharpWorkflow<PlaceOrder, CheckoutSignal, CheckoutOutcome>>.GetMethod("Define"))
    Assert.True(factory.IsDefined(typeof<NoCompilerInliningAttribute>, false))

[<Fact>]
let ``FSharp checkout reserves and charges in order with native payloads`` () = task {
    use fixture = new Fixture()
    let provider = CheckoutService()
    use! host = fixture.Start(provider)
    let run = checkout host
    let! _ = run.Start(order, fixture.Token)
    let! outcome = run.WaitForOutcome(fixture.Token)
    Assert.Equal(OrderPlaced "card-17", outcome)
    Assert.Equal<string>([|"reserve:one,two"; "charge"|], provider.Calls)
    let request, delivery = Assert.Single(provider.Charges)
    Assert.Equal({ Reservation = "reservation-17"; Total = 40; Note = Some order.Order }, request)
    Assert.Equal(1, delivery.Attempt)
    let! finished = run.GetStatusAsync(fixture.Token)
    for step in finished.History do
        Assert.DoesNotContain(order.Order, nonNull step.Key.Expression)
    let codecs = system host |> fun system -> system.Serialization
    let serializer = codecs.FindSerializerFor(request)
    let manifest = Akka.Serialization.Serialization.ManifestFor(serializer, request)
    Assert.Equal(request, serializer.FromBinary(serializer.ToBinary(request), manifest) :?> ChargeRequest)
    do! host.StopAsync(fixture.Token)
}

[<Fact>]
let ``FSharp checkout undoes a declined charge`` () = task {
    use fixture = new Fixture()
    let provider = CheckoutService(ChargeAnswer = fun _ -> Task.FromResult(Declined "no funds"))
    use! host = fixture.Start(provider)
    let run = checkout host
    let! _ = run.Start(order, fixture.Token)
    let! outcome = run.WaitForOutcome(fixture.Token)
    Assert.Equal(OrderFailed "no funds", outcome)
    Assert.Equal<string>([|"reserve:one,two"; "charge"; "undo:reservation-17"|], provider.Calls)
    do! host.StopAsync(fixture.Token)
}

let private needsOperator () =
    CheckoutService(ChargeAnswer = fun _ -> Task.FromException<ChargeAnswer>(InvalidOperationException("provider offline")))

let private atWait (run: WorkflowRunRef<PlaceOrder, CheckoutSignal, CheckoutOutcome>) ct =
    run.WaitForStatusAsync((fun status ->
        match status.Operation with
        | null -> false
        | operation -> operation.Kind = "Wait"), ct)

[<Fact>]
let ``FSharp checkout consumes a typed cancel at its wait`` () = task {
    use fixture = new Fixture()
    let provider = needsOperator ()
    use! host = fixture.Start(provider)
    let run = checkout host
    let! _ = run.Start(order, fixture.Token)
    let! _ = atWait run fixture.Token
    let! status = run.Signal(Cancel("duplicate", "billing"), "cancel-17", fixture.Token)
    Assert.Equal(WorkflowSignalStatus.Accepted, status)
    let! outcome = run.WaitForOutcome(fixture.Token)
    Assert.Equal(OrderCancelled("duplicate", "billing"), outcome)
    Assert.Equal<string>([|"reserve:one,two"; "charge"; "ticket:order-17"; "undo:reservation-17"|], provider.Calls)
    do! host.StopAsync(fixture.Token)
}

[<Fact>]
let ``FSharp checkout starts once and repeated starts return its outcome`` () = task {
    use fixture = new Fixture()
    let provider = needsOperator ()
    use! host = fixture.Start(provider)
    let run = checkout host
    let! first = run.Start(order, fixture.Token)
    Assert.IsType<Started>(first.Value) |> ignore
    let! _ = atWait run fixture.Token
    let! second = run.Start({ order with Total = 99 }, fixture.Token)
    Assert.IsType<AlreadyRunning>(second.Value) |> ignore
    let! _ = run.Signal(Abandon, "abandon", fixture.Token)
    let! outcome = run.WaitForOutcome(fixture.Token)
    let! third = run.Start(order, fixture.Token)
    Assert.Equal(OrderFailed "provider offline", outcome)
    Assert.Equal(outcome, Assert.IsType<AlreadyFinished<CheckoutOutcome>>(third.Value).Outcome)
    Assert.Equal(order.Total, (fst (Assert.Single(provider.Charges))).Total)
    do! host.StopAsync(fixture.Token)
}

[<Fact>]
let ``FSharp operator retries only the failed charge`` () = task {
    use fixture = new Fixture()
    let provider = CheckoutService(ChargeAnswer = fun attempt ->
        if attempt = 1 then Task.FromException<ChargeAnswer>(InvalidOperationException("provider offline"))
        else Task.FromResult(Charged "retried"))
    use! host = fixture.Start(provider)
    let run = checkout host
    let! _ = run.Start(order, fixture.Token)
    let! _ = atWait run fixture.Token
    let! _ = run.Signal(RetryCharge, "retry", fixture.Token)
    let! outcome = run.WaitForOutcome(fixture.Token)
    Assert.Equal(OrderPlaced "retried", outcome)
    Assert.Equal<string>([|"reserve:one,two"; "charge"; "ticket:order-17"; "charge"|], provider.Calls)
    do! host.StopAsync(fixture.Token)
}

[<Fact>]
let ``FSharp checkout replays to the same SQLite step after host restart`` () = task {
    use fixture = new Fixture()
    let first = needsOperator ()
    let! waiting = task {
        use! host = fixture.Start(first)
        let run = checkout host
        let! _ = run.Start(order, fixture.Token)
        let! snapshot = atWait run fixture.Token
        do! host.StopAsync(fixture.Token)
        return snapshot
    }
    let second = CheckoutService()
    let! outcome = task {
        use! host = fixture.Start(second)
        let run = checkout host
        let! snapshot = atWait run fixture.Token
        Assert.Equal(waiting.SequenceNr, snapshot.SequenceNr)
        Assert.Equal(waiting.State.Step, snapshot.State.Step)
        Assert.Equal<StoredWorkflowStep>(waiting.State.History, snapshot.State.History)
        Assert.Empty(second.Calls)
        let! _ = run.Signal(RetryCharge, "retry", fixture.Token)
        let! outcome = run.WaitForOutcome(fixture.Token)
        Assert.Equal<string>([|"charge"|], second.Calls)
        do! host.StopAsync(fixture.Token)
        return outcome
    }
    use! reader = fixture.Start(CheckoutService())
    let! finished = (checkout reader).WaitForOutcome(fixture.Token)
    Assert.Equal(OrderPlaced "card-17", outcome)
    Assert.Equal(outcome, finished)
    do! reader.StopAsync(fixture.Token)
}

[<Fact>]
let ``FSharp joins children and matches timed wait results exhaustively`` () = task {
    use fixture = new Fixture()
    use! host = fixture.Start(CheckoutService(), fun builder ->
        builder.WithFSharpWorkflow(Approval.Definition).WithFSharpWorkflow(Audit.Definition) |> ignore)
    let run = Audit.Definition.Ref(system host, WorkflowId "audit-17")
    let! _ = run.Start("reviewer", fixture.Token)
    let! outcome = run.WaitForOutcome(fixture.Token)
    Assert.Equal(Approved "reviewer-second", outcome)
    let! status = run.GetStatusAsync(fixture.Token)
    Assert.Equal(3, status.History |> Seq.filter (fun step -> step.AnswerKind = WorkflowAnswerKind.Child) |> Seq.length)
    do! host.StopAsync(fixture.Token)
}

[<Fact>]
let ``FSharp binds a typed entity ask and returns a nested durable expression`` () = task {
    use fixture = new Fixture()
    use! host = fixture.Start(CheckoutService(), fun builder ->
        builder.WithCustomSerializer(Func<ExtendedActorSystem, Akka.Serialization.SerializerDetails>(
            Akka.Durable.CrashHost.CrashSerializer.CreateSerializerDetails))
            .WithDurableEntity(Akka.Durable.CrashHost.CrashEntity.Definition)
            .WithFSharpWorkflow(ConfirmationWorkflow.Definition)
        |> ignore)
    let run = ConfirmationWorkflow.Definition.Ref(system host, WorkflowId "confirmation")
    let! _ = run.Start("confirmed", fixture.Token)
    let! outcome = run.WaitForOutcome(fixture.Token)
    Assert.Equal("confirmed", outcome)
    do! host.StopAsync(fixture.Token)
}

type Unstorable = { Callback: unit -> unit }

[<Fact>]
let ``FSharp host rejects an unstorable call payload at startup`` () = task {
    use fixture = new Fixture()
    let! error = Assert.ThrowsAnyAsync<Exception>(fun () ->
        fixture.Start(CheckoutService(), fun builder ->
            builder.WithFSharpWorkflow(Approval.Definition, callPayloads = [|typeof<Unstorable>|]) |> ignore) :> Task)
    Assert.Contains(nonNull typeof<Unstorable>.FullName, error.ToString())
    Assert.Contains("cannot store", error.ToString())
}


[<Theory>]
[<InlineData(true)>]
[<InlineData(false)>]
let ``FSharp refuses an unbound call argument or answer before invoking the service`` missingArgument = task {
    use fixture = new Fixture()
    let provider = CheckoutService()
    let registered, missing =
        if missingArgument then typeof<ChargeAnswer>, typeof<ChargeRequest>
        else typeof<ChargeRequest>, typeof<ChargeAnswer>
    use! host = fixture.Start(provider, callPayloads = [|registered|])
    let run = checkout host
    let! _ = run.Start(order, fixture.Token)
    let! parked = run.WaitForStatusAsync((fun status -> status.State = WorkflowRunState.Parked), fixture.Token)
    Assert.Contains(nonNull missing.FullName, nonNull parked.State.Error)
    Assert.Equal(Nullable 2, parked.State.Step)
    Assert.Equal<string>([|"reserve:one,two"|], provider.Calls)
    Assert.Empty(provider.Charges)
    do! host.StopAsync(fixture.Token)
}

type ReplayOriginal(provider: CheckoutService) =
    inherit FSharpWorkflow<string, ApprovalSignal, string>()

    static member Definition = ReplayOriginal.Define<ReplayOriginal>("fsharp-replay")

    override _.Run(input, ctx: FSharpWorkflowContext<ApprovalSignal>) = durable {
        do! ctx.Call(fun () -> provider.OpenTicket(input))
        let! (Approve by) = ctx.Wait()
        return by
    }

type RacedCheckout(provider: CheckoutService) =
    inherit FSharpWorkflow<ChargeRequest, ApprovalSignal, string>()

    static member Definition = RacedCheckout.Define<RacedCheckout>("fsharp-raced-checkout")

    override _.Run(request, ctx: FSharpWorkflowContext<ApprovalSignal>) = durable {
        let handle = ctx.Start(fun () -> provider.Charge(request, Durable.Delivery, Durable.Token))
        let rec wait held = durable {
            match! ctx.Wait(handle) with
            | CallWaitResult.Answered (Charged id) -> return $"{held}/{id}"
            | CallWaitResult.Answered (Declined reason) -> return reason
            | CallWaitResult.Answered (NeedsOperator reason) -> return reason
            | CallWaitResult.Signal (Approve "stop") ->
                let! _ = handle.Stop()
                return "stopped/billing"
            | CallWaitResult.Signal (Approve by) -> return! wait by
            | CallWaitResult.Deadline _ -> return "deadline"
        }
        return! wait "no signal"
    }

[<Theory>]
[<InlineData(false)>]
[<InlineData(true)>]
let ``FSharp can wait again on a call or stop it in durable`` stop = task {
    use fixture = new Fixture()
    let provider = CheckoutService()
    let started = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    let answer = TaskCompletionSource<ChargeAnswer>(TaskCreationOptions.RunContinuationsAsynchronously)
    provider.ChargeAnswer <- fun _ -> started.SetResult(); answer.Task
    let ct = fixture.Token
    use! host = fixture.Start(provider, fun builder ->
        builder.WithFSharpWorkflow(RacedCheckout.Definition, callPayloads = [|typeof<ChargeAnswer>|]) |> ignore)
    let run = RacedCheckout.Definition.Ref(system host, WorkflowId "race")
    let! _ = run.Start({ Reservation = "invoice"; Total = 42; Note = None }, ct)
    do! started.Task.WaitAsync(ct)
    let! signal = run.Signal(Approve (if stop then "stop" else "billing"), "during-call", ct)
    Assert.Equal(WorkflowSignalStatus.Accepted, signal)
    let! waiting = run.GetStatusAsync(ct)
    let step = Assert.Single(waiting.History)
    Assert.Equal(2, step.Step)
    Assert.Equal(WorkflowAnswerKind.Signal, step.AnswerKind)
    if not stop then Assert.Equal(WorkflowRunState.Running, waiting.State)
    answer.SetResult(Charged "settled")
    let! outcome = run.WaitForOutcome(ct)
    Assert.Equal((if stop then "stopped/billing" else "billing/settled"), outcome)
    let! status = run.GetStatusAsync(ct)
    if stop then Assert.Single(status.History) |> ignore
    else Assert.Equal(WorkflowAnswerKind.Value, status.History.[0].AnswerKind)
    Assert.Single(provider.Charges) |> ignore
    do! host.StopAsync(ct)
}

type ReplayChanged(provider: CheckoutService) =
    inherit FSharpWorkflow<string, ApprovalSignal, string>()

    static member Definition = ReplayChanged.Define<ReplayChanged>("fsharp-replay")

    override _.Run(_: string, ctx: FSharpWorkflowContext<ApprovalSignal>) = durable {
        do! ctx.Call(fun () -> provider.ReopenTicket("different request"))
        let! (Approve by) = ctx.Wait()
        return by
    }

[<Fact>]
let ``FSharp parks a replay when the quoted call changes at the same position`` () = task {
    use fixture = new Fixture()
    let id = WorkflowId "quote"
    let ct = fixture.Token
    do! task {
        use! host = fixture.Start(CheckoutService(), fun builder -> builder.WithFSharpWorkflow(ReplayOriginal.Definition) |> ignore)
        let run = ReplayOriginal.Definition.Ref(system host, id)
        let! _ = run.Start("captured request", ct)
        let! _ = run.WaitForStatusAsync((fun status -> status.Step = Nullable 2), ct)
        do! host.StopAsync(ct)
    }

    let provider = CheckoutService()
    use! reader = fixture.Start(provider, fun builder -> builder.WithFSharpWorkflow(ReplayChanged.Definition) |> ignore)
    let run = ReplayChanged.Definition.Ref(system reader, id)
    let! parked = run.WaitForStatusAsync((fun status -> status.State = WorkflowRunState.Parked), ct)
    let error = nonNull parked.State.Error
    Assert.Contains("step 1", error)
    Assert.Contains("Recorded:", error)
    Assert.Contains("CheckoutService.OpenTicket ", error)
    Assert.Contains("CheckoutService.ReopenTicket ", error)
    Assert.Contains("different request", error)
    Assert.DoesNotContain("captured request", error)
    Assert.Empty(provider.Calls)
    do! reader.StopAsync(ct)
}


[<Fact>]
let ``The durable surface reads compiled FSharp call quotations`` () =
    let builder = AkkaConfigurationBuilder(ServiceCollection(), "fsharp-surface")
    builder.WithFSharpWorkflow(Checkout.Definition, callPayloads = [| typeof<ChargeRequest>; typeof<ChargeAnswer> |]) |> ignore
    let surface = Akka.Durable.TestKit.DurableSurface.Generate(builder)
    Assert.Contains("workflow \"fsharp-checkout\" operation", surface)
    let serviceName = nonNull typeof<CheckoutService>.FullName
    Assert.Contains(serviceName + ".Reserve", surface)
    Assert.Contains(serviceName + ".Charge", surface)
    Assert.DoesNotContain("unresolved:", surface)
