module Akka.Durable.FSharp.Tests.CompileSpecs

open System
open System.Diagnostics
open System.IO
open System.Threading
open Akka.Durable
open Akka.Durable.FSharp
open Xunit

let private compile source = task {
    let sdk = Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") |> Option.ofObj |> Option.defaultValue "dotnet"
    let file = Path.Combine(Path.GetTempPath(), $"durable-fsharp-{Guid.NewGuid():N}.fsx")
    let reference (t: Type) = "#r @\"" + t.Assembly.Location.Replace("\"", "\"\"") + "\""
    let header =
        String.concat "\n"
            [ reference typeof<Akka.Done>
              reference typeof<Durable<int>>
              reference typeof<DurableBuilder>
              "open Akka.Durable.FSharp" ]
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

[<Theory>]
[<InlineData("System.Threading.Tasks.Task.FromResult(1)")>]
[<InlineData("async { return 1 }")>]
[<InlineData("System.Threading.Tasks.ValueTask<int>(1)")>]
[<InlineData("System.DateTimeOffset.UtcNow")>]
let ``durable rejects non workflow bindings at compile time`` (operation: string) = task {
    let! code, output = compile $"let run () = durable {{ let! answer = {operation} in return answer }}"
    Assert.NotEqual(0, code)
    Assert.True(output.Contains("FS0041", StringComparison.Ordinal), output)
    Assert.Contains("Bind", output)
}

[<Fact>]
let ``durable does not permit try finally across a suspension`` () = task {
    let! code, output = compile "let run () = durable { try return 1 finally () }"
    Assert.NotEqual(0, code)
    Assert.True(output.Contains("FS0708", StringComparison.Ordinal), output)
    Assert.Contains("TryFinally", output)
}

[<Theory>]
[<InlineData("WaitResult<int>", "WaitResult.Signal value")>]
[<InlineData("ChildWaitResult<int, int>", "ChildWaitResult.Child value")>]
let ``matching only one wait case is a compiler error with exhaustive checking`` kind arm = task {
    let! code, output = compile $"let read (result: {kind}) = match result with | {arm} -> value"
    Assert.NotEqual(0, code)
    Assert.True(output.Contains("FS0025", StringComparison.Ordinal), output)
}


[<Fact>]
let ``durable rejects return from a Task at compile time`` () = task {
    let! code, output = compile "let run () = durable { return! System.Threading.Tasks.Task.FromResult(1) }"
    Assert.NotEqual(0, code)
    Assert.True(output.Contains("FS0041", StringComparison.Ordinal), output)
    Assert.Contains("ReturnFrom", output)
}

[<Fact>]
let ``an FSharp ref refuses a signal from a different union at compile time`` () = task {
    let! code, output = compile """
open Akka.Durable
type PaymentSignal = Pay of int
type ShippingSignal = Ship of string
let send (run: WorkflowRunRef<string, PaymentSignal, string>) = run.Signal(Ship "order")
"""
    Assert.NotEqual(0, code)
    Assert.True(output.Contains("FS0001", StringComparison.Ordinal), output)
    Assert.Contains("PaymentSignal", output)
    Assert.Contains("ShippingSignal", output)
}
