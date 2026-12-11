module Akka.Durable.FSharp.Tests.CheckoutWorkflowSpecs

#nowarn "44" // These tests exercise the durable-await compatibility API.

open Akka.Actor
open Akka.Durable
open Akka.Durable.CrashHost
open Akka.Hosting
open Akka.Persistence.Hosting
open Microsoft.Extensions.DependencyInjection
open Microsoft.Extensions.Hosting
open Xunit

let private withWorkflow test = task {
    let ct = TestContext.Current.CancellationToken
    use host =
        HostBuilder()
            .ConfigureServices(fun services ->
                services.AddAkka("fsharp-workflows", fun builder ->
                    builder.WithInMemoryJournal() |> ignore
                    builder.WithCustomSerializer(System.Func<ExtendedActorSystem, Akka.Serialization.SerializerDetails>(CrashSerializer.CreateSerializerDetails)) |> ignore
                    WorkflowHosting.WithDurableWorkflow(builder, CrashChild.Definition, null, null) |> ignore)
                |> ignore)
            .Build()
    do! host.StartAsync(ct)
    let system = host.Services.GetRequiredService<ActorSystem>()
    let run = CrashChild.Definition.Ref(system, WorkflowId "fsharp")
    do! test run ct
    do! host.StopAsync(ct)
}

[<Fact>]
let ``FSharp starts, signals and reads a typed workflow run`` () =
    withWorkflow (fun run ct -> task {
        let! start = run.Start("first", ct)
        Assert.IsType<Started>(start.Value) |> ignore
        let! repeated = run.Start("ignored", ct)
        Assert.IsType<AlreadyRunning>(repeated.Value) |> ignore

        let! accepted = run.Signal(CrashSignal(Approve "approved"), "approve-1", ct)
        Assert.Equal(WorkflowSignalStatus.Accepted, accepted)
        let! outcome = run.WaitForOutcome ct
        Assert.Equal("approved", outcome)

        let! completed = run.Start("ignored", ct)
        let finished = Assert.IsType<AlreadyFinished<string>>(completed.Value)
        Assert.Equal("approved", finished.Outcome)
    })

[<Fact>]
let ``FSharp reads the consumed signal and refuses signals after completion`` () =
    withWorkflow (fun run ct -> task {
        let! _ = run.Start("first", ct)
        let! _ = run.Signal(CrashSignal(Approve "approved"), "approve-1", ct)
        let! _ = run.WaitForOutcome ct
        let! status = run.GetStatusAsync ct
        let step = Assert.Single(status.History)
        Assert.Equal("approve-1", step.SignalId)
        let! closed = run.Signal(CrashSignal(Approve "late"), "approve-2", ct)
        Assert.Equal(WorkflowSignalStatus.Closed, closed)
    })
