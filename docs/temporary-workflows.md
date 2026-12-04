# Temporary workflows

Use a plain `Task` when a method can carry its inputs through to a result. Use a temporary workflow when
another part of the same process needs to send a typed signal while that method is running. An import preview
can wait for a user's choice about whether to show details.

```csharp
var run = TemporaryWorkflow.Start<ChoosePreview, string>(async workflow =>
{
    await Console.Out.WriteLineAsync("Preparing the import preview.");
    var selection = await workflow.ReceiveAsync();
    return selection.IncludeDetails ? "Preview: 3 rows, 1 missing email." : "Preview: 3 rows.";
}, stopping.Token);

run.TrySignal(new ChoosePreview(IncludeDetails: true));
Console.WriteLine(await run.Completion);
```

Run the [complete example](../samples/TemporaryWorkflow/Program.cs) from the repository root.

```sh
dotnet run --project samples/TemporaryWorkflow/Akka.Durable.Samples.TemporaryWorkflow.csproj
```

A signal can arrive before the body starts waiting. `TrySignal` returns `true` when it puts the signal in the
inbox. The body reads signals in the order they enter the inbox. `TrySignal` returns `false` when the inbox is
full, the lifetime token is canceled, or the run has ended. The inbox holds up to 32 signals by default. Set
`signalCapacity` when starting the run to change that limit.

Each call to `Start` creates a new run. Keep the returned handle where the sender can reach it in the same
process. Await `Completion` for the result, exception, or cancellation. When the body exits, the workflow clears
unread signals and closes the inbox.

Pass a lifetime token to `Start`. A generic host can supply `IHostApplicationLifetime.ApplicationStopping`.
Canceling that token rejects new signals and cancels a pending `ReceiveAsync`. Pass `workflow.CancellationToken`
to cancellable I/O and delays. The body still has to return or throw before `Completion` settles, so await
`Completion` if the host needs to give the body time to clean up. The example uses a token source wired to Ctrl+C.

The run, buffered signals, pending waits, and result live in process memory. An abrupt process exit loses all of
them and may interrupt in-flight I/O. This API creates no actor, journal, or reminder. If you need to recover
workflow state after a restart, model the process as a [durable workflow](workflows.md).
