// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Actor;
using Akka.Durable.TestKit;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

using Read = StateSnapshot<WorkflowRunStatus<string>>;

public sealed class WorkflowSequenceNrSpecs(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    private readonly TaskCompletionSource<int> _price = new(TaskCreationOptions.RunContinuationsAsynchronously);

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services) =>
        services.AddSingleton<IAwaitPrice>(new AwaitPriceService(_price.Task));

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        builder.WithCustomSerializer(AwaitInvoiceSerializer.CreateSerializerDetails).WithDurableWorkflow(AwaitPriceV1.Definition);

    private WorkflowRunRef<AwaitInvoice, AwaitInvoiceSignal, string> Run(string id) =>
        AwaitPriceV1.Definition.Ref(Sys, new WorkflowId(id));

    private Task<Read> Latest(string id) => Run(id).WaitForStatusAsync(_ => true, AskCancellation());

    [Theory]
    [InlineData("read")]
    [InlineData("payment")]
    [InlineData("stop")]
    public async Task A_workflow_that_was_never_started_reads_zero_and_a_refusal_does_not_move_it(string request)
    {
        const string id = "n0";
        Assert.Equal(0, (await Latest(id)).SequenceNr);
        if (request != "read")
            Assert.Equal(WorkflowSignalStatus.NotStarted,
                await Run(id).Signal(new AwaitVoid(request, "operator"), request, AskCancellation()));
        Assert.Equal(0, (await Latest(id)).SequenceNr);
    }

    [Fact]
    public async Task The_sequence_advances_on_a_held_signal_and_each_committed_answer()
    {
        const string id = "n1";
        var run = Run(id);
        var notStarted = await Latest(id);
        await run.Start(new AwaitInvoice(id), AskCancellation());
        var started = await Latest(id);
        Assert.True(started.SequenceNr > notStarted.SequenceNr);
        Assert.Equal(1, started.State.Step);
        Assert.Equal(started.SequenceNr, (await Latest(id)).SequenceNr);

        await run.Signal(new AwaitVoid("close", "operator"), "close", AskCancellation());
        var held = await Latest(id);
        Assert.True(held.SequenceNr > started.SequenceNr);
        Assert.Equal(started.State.Operation, held.State.Operation);
        Assert.Empty(held.State.History);

        _price.SetResult(7);
        var finished = await run.WaitForStatusAsync(s => s.State == WorkflowRunState.Finished, AskCancellation());
        Assert.Equal(held.SequenceNr + 3, finished.SequenceNr); // call answer, signal answer and run outcome
        Assert.Equal("7/close/operator", finished.State.Outcome);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_sequence_and_committed_answers_survive_an_actor_restart(bool finished)
    {
        const string id = "n2";
        var run = Run(id);
        await run.Start(new AwaitInvoice(id), AskCancellation());
        _price.SetResult(7);
        if (finished) await run.Signal(new AwaitVoid("close", "operator"), "close", AskCancellation());
        var before = await run.WaitForStatusAsync(s => finished ? s.State == WorkflowRunState.Finished : s.Step == 2,
            AskCancellation());

        var host = LocalEntityHost.ActorName(new EntityTypeName(AwaitPriceV1.Definition.Name.Value));
        var actor = await Sys.ActorSelection($"/user/{host}/{id}").ResolveOne(TimeSpan.FromSeconds(5), TestCancellation);
        Watch(actor);
        actor.Tell(PoisonPill.Instance);
        await ExpectTerminatedAsync(actor, cancellationToken: TestCancellation);

        var after = await Latest(id);
        Assert.Equal(before.SequenceNr, after.SequenceNr);
        Assert.Equal(before.State.State, after.State.State);
        Assert.Equal(before.State.Outcome, after.State.Outcome);
        Assert.Equal(before.State.History.AsEnumerable(), after.State.History);
    }
}
