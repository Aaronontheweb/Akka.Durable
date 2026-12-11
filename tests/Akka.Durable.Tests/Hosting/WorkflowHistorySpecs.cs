// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Durable.TestKit;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class WorkflowHistorySpecs(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    protected override bool VerifyMessageSerialization => true;

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services) =>
        services.AddSingleton<OriginalPrice>();

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        builder.WithCustomSerializer(AwaitInvoiceSerializer.CreateSerializerDetails)
            .WithDurableWorkflow(Original.Definition);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_recorded_path_replays_offline_and_reports_the_old_and_new_keys(bool finish)
    {
        var run = WorkflowRun(Original.Definition, "history");
        await run.Start(new AwaitInvoice("invoice"), AskCancellation());
        var waiting = (await run.WaitForStatusAsync(status => status.Operation?.Kind == "Wait", AskCancellation())).State;
        var call = Assert.Single(waiting.History).Key;
        Assert.Null(call.Target);
        Assert.StartsWith("history.read ", call.Operation);
        Assert.Equal("() => price.Read(input.Id)", call.Expression);
        if (finish)
        {
            await run.Signal(new AwaitVoid("valid", "operator"), "approved", AskCancellation());
            Assert.Equal("7/valid", await run.WaitForOutcome(AskCancellation()));
        }

        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var history = Path.Combine(directory.FullName, "invoice.json");
            await WorkflowHistory.RecordAsync(history, run, AskCancellation());
            WorkflowHistory.Replay(history, new Moved(new MovedPrice()));

            var error = Assert.Throws<WorkflowReplayException>(() =>
                WorkflowHistory.Replay(history, new Moved(new MovedPrice(), changed: true)));
            Assert.Equal(1, error.Step);
            Assert.Equal(call, error.Recorded);
            Assert.StartsWith("history.read.changed ", error.Current!.Operation);
            Assert.Equal("() => service.FetchChanged(input.Id)", error.Current.Expression);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    public sealed class OriginalPrice
    {
        [Durable("history.read")]
        public Task<int> Read(string id) => Task.FromResult(7);
    }

    public sealed class MovedPrice
    {
        [Durable("history.read")]
        public Task<int> Fetch(string id) => throw new InvalidOperationException("Replay must use the recorded answer.");

        [Durable("history.read.changed")]
        public Task<int> FetchChanged(string id) => throw new InvalidOperationException("Replay must report the changed operation.");
    }

    public sealed class Original(OriginalPrice price) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
    {
        public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<Original>("history-test");

        protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
        {
            var handle = ctx.Start(() => price.Read(input.Id));
            var count = (await ctx.Wait(handle)).Value is WorkflowCallAnswered<int> answer
                ? answer.Answer : throw new InvalidOperationException("Expected the call to answer.");
            var signal = await ctx.Wait();
            return $"{count}/{((AwaitVoid)signal.Value).Reason}";
        }
    }

    private sealed class Moved(MovedPrice service, bool changed = false) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
    {
        protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
        {
            var count = changed ? await ctx.Call(() => service.FetchChanged(input.Id))
                : await ctx.Call(() => service.Fetch(input.Id));
            var signal = await ctx.Wait();
            return $"{count}/{((AwaitVoid)signal.Value).Reason}";
        }
    }
}
