module Akka.Durable.FSharp.Tests.CompileSpecs

open System
open System.Diagnostics
open System.IO
open System.Threading
open Akka.Durable
open Xunit

let private compile source = task {
    let sdk = Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") |> Option.ofObj |> Option.defaultValue "dotnet"
    let file = Path.Combine(Path.GetTempPath(), $"durable-fsharp-{Guid.NewGuid():N}.fsx")
    let reference (t: Type) = "#r @\"" + t.Assembly.Location.Replace("\"", "\"\"") + "\""
    let header =
        String.concat "\n"
            [ reference typeof<Akka.Done>
              reference typeof<WorkflowId>
              "open Akka.Durable" ]
    try
        File.WriteAllText(file, header + "\n" + source)
        let start = ProcessStartInfo(sdk, RedirectStandardError = true, RedirectStandardOutput = true)
        for arg in ["fsi"; "--nologo"; "--warnaserror+"; "--exec"; file] do
            start.ArgumentList.Add(arg)
        use compiler = nonNull (Process.Start(start))
        use timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken)
        timeout.CancelAfter(TimeSpan.FromSeconds(30.))
        let stdout = compiler.StandardOutput.ReadToEndAsync(timeout.Token)
        let stderr = compiler.StandardError.ReadToEndAsync(timeout.Token)
        try
            do! compiler.WaitForExitAsync(timeout.Token)
        finally
            if not compiler.HasExited then compiler.Kill(entireProcessTree = true)
        let! output = stdout
        let! errors = stderr
        return compiler.ExitCode, output + errors
    finally
        File.Delete(file)
}

[<Fact>]
let ``an FSharp ref refuses a signal from a different union at compile time`` () = task {
    let! code, output = compile """
open Akka.Durable
type PaymentSignal = Pay of int
type ShippingSignal = Ship of string
let send (run: StepWorkflowRunRef<string, PaymentSignal, string>) = run.Signal(Ship "order")
"""
    Assert.NotEqual(0, code)
    Assert.True(output.Contains("FS0001", StringComparison.Ordinal), output)
    Assert.Contains("PaymentSignal", output)
    Assert.Contains("ShippingSignal", output)
}

[<Theory>]
[<InlineData("answer", "Computed result", "Add result")>]
[<InlineData("gaveUp", "Failed failure.Reason", "Clear")>]
let ``effect mappers cannot return a command`` mapper valid invalid = task {
    let source = """
open System.Threading.Tasks
open Akka.Durable
type Command = Add of int | Clear
type Outcome = Computed of int | Failed of WorkGiveUpReason
type Event = Added of int
type Compute = { Amount: int }
type Calculator = abstract Compute: int -> Task<int>
let definition =
    EntityDefinition<int, Command, Event, Outcome>(
        EntityTypeName("calc"),
        (fun _ -> 0),
        (fun _ _ ctx -> ctx.None()),
        (fun _ outcome ctx ->
            match outcome with
            | Computed value -> ctx.Persist(Added value)
            | Failed _ -> ctx.None()),
        (fun state (Added value) -> state + value),
        effects = (fun effects -> effects.Effect(
            (fun (context: EffectContext) (service: Calculator) (effect: Compute) -> service.Compute(effect.Amount)),
            answer = (fun _ result -> Computed result),
            gaveUp = (fun _ (failure: WorkGaveUp) -> Failed failure.Reason),
            retry = Retry.Once)))
"""
    let! baseline, diagnostics = compile source
    Assert.True((baseline = 0), diagnostics)
    let! code, output = compile (source.Replace(valid, invalid, StringComparison.Ordinal))
    Assert.NotEqual(0, code)
    Assert.True(output.Contains("FS0041", StringComparison.Ordinal), output)
    Assert.Contains($"Argument '{mapper}' doesn't match", output)
    Assert.Contains("Outcome", output)
    Assert.Contains("Command", output)
}

[<Theory>]
[<InlineData("result with bounded retries", true, "retry = Retry.Once", "FS0041")>]
[<InlineData("result with a guard", true, "guard = (fun _ _ -> true)", "FS0507")>]
[<InlineData("result with a deadline", true, "notAfter = (fun _ -> Nullable(DateTimeOffset.UnixEpoch))", "FS0507")>]
// A handler without a result has two shapes, with and without a service, so F# needs the give-up lambda's types.
[<InlineData("completion with bounded retries", false, "retry = Retry.Once", "FS0041")>]
[<InlineData("completion with a guard", false, "guard = (fun _ _ -> true)", "FS0507")>]
[<InlineData("completion with a deadline", false, "notAfter = (fun _ -> Nullable(DateTimeOffset.UnixEpoch))", "FS0507")>]
let ``FSharp effects that can give up require a mapper`` (_caseName: string) withResult (stop: string) (diagnostic: string) = task {
    let handler =
        if withResult then "Task.FromResult(1)), answer = (fun _ result -> result)"
        else "Task.CompletedTask)"
    let source = $"""
open System
open System.Threading.Tasks
open Akka.Durable
type Send = {{ Value: int }}
let definition =
    EntityDefinition<int, int, int, int>(
        EntityTypeName("result"), (fun _ -> 0), (fun _ _ ctx -> ctx.Ignore()),
        (fun _ _ ctx -> ctx.Ignore()), (fun state _ -> state),
        effects = (fun effects -> effects.Effect((fun (_: EffectContext) (_: Send) -> {handler}, {stop}GIVE_UP)))
"""
    let! baseline, diagnostics = compile (source.Replace("GIVE_UP", ", gaveUp = (fun (effect: Send) (failure: WorkGaveUp) -> effect.Value + failure.Delivery.Attempt)"))
    Assert.True((baseline = 0), diagnostics)
    let! code, output = compile (source.Replace("GIVE_UP", ""))
    Assert.NotEqual(0, code)
    Assert.Contains(diagnostic, output)
    if diagnostic = "FS0193" then
        Assert.Contains("BoundedRetry", output)
        Assert.Contains("UnboundedRetry", output)
    else
        Assert.Contains("Effect", output)
}

[<Fact>]
let ``FSharp ack only entities reject bounded effect retries`` () = task {
    let source = """
open System
open System.Threading.Tasks
open Akka.Durable
let definition =
    EntityDefinition<int, int, int>(
        EntityTypeName("ack"), (fun _ -> 0), (fun _ _ ctx -> ctx.Ignore()), (fun state _ -> state),
        effects = (fun effects -> effects.Effect((fun (_: EffectContext) (_: string) -> Task.CompletedTask), retry = POLICY)))
"""
    let! baseline, diagnostics = compile (source.Replace("POLICY", "Retry.UntilAcknowledged(TimeSpan.FromSeconds(1.), TimeSpan.FromSeconds(1.))"))
    Assert.True((baseline = 0), diagnostics)
    let! code, output = compile (source.Replace("POLICY", "Retry.Once"))
    Assert.NotEqual(0, code)
    Assert.Contains("UnboundedRetry", output)
}
