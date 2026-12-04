using Akka.Durable;

using var stopping = new CancellationTokenSource();
Console.CancelKeyPress += (_, key) =>
{
    key.Cancel = true;
    stopping.Cancel();
};

var run = TemporaryWorkflow.Start<ChoosePreview, string>(async workflow =>
{
    await Console.Out.WriteLineAsync("Preparing the import preview.");
    var selection = await workflow.ReceiveAsync();
    return selection.IncludeDetails ? "Preview: 3 rows, 1 missing email." : "Preview: 3 rows.";
}, stopping.Token);

// An event handler in the same process can send this selection.
run.TrySignal(new ChoosePreview(IncludeDetails: true));
await Console.Out.WriteLineAsync(await run.Completion);

internal sealed record ChoosePreview(bool IncludeDetails);
