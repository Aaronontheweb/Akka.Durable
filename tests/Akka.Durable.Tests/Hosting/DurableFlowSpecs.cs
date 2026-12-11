// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using System.Threading.Channels;
using Akka.Actor;
using Akka.Hosting;
using Akka.Durable.Streams;
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.TestKit;
using Akka.Streams;
using Akka.Streams.Dsl;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

/// <summary>
/// Each public flow and source, hosted through the public API, to show that it is wired to the right call. How the
/// stage behaves (limits, deadlines, cancelling) is shown on the stage itself, in <see cref="DurableStageSpecs"/>.
/// </summary>
public sealed class DurableFlowSpecs(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(10);

    private Task<int> _price = Task.FromResult(100);

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services) =>
        services.AddSingleton<IAwaitPrice>(_ => new AwaitPriceService(_price))
            .AddSingleton<EffectRecorder>().AddSingleton<Gate>().AddScoped<ScopedRecorder>()
            .AddCounterServices();

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        builder.WithCustomSerializer(CounterSerializer.CreateSerializerDetails).WithDurableEntity(Counter.Definition)
            .WithCustomSerializer(AwaitInvoiceSerializer.CreateSerializerDetails).WithDurableWorkflow(AwaitPriceV1.Definition);

    private IMaterializer Materializer => Sys.Materializer();

    private WorkflowRunRef<AwaitInvoice, AwaitInvoiceSignal, string> Run(WorkflowId id) => AwaitPriceV1.Definition.Ref(Sys, id);
    private WorkflowRunRef<AwaitInvoice, AwaitInvoiceSignal, string> Run(string id) => Run(new WorkflowId(id));

    private void HoldPrice() => _price = new TaskCompletionSource<int>().Task;

    private static string Say(Answer<StartResult<string>> answer) =>
        answer switch
        {
            StartResult<string> result => result switch
            {
                Started => "started",
                AlreadyRunning => "already running",
                AlreadyFinished<string> => "already finished",
                AlreadyParked => "already parked",
            },
            TimedOut => "timed out",
            Failed failed => failed.Error.Message,
        };

    [Fact]
    public async Task Ask_pairs_each_input_with_the_reply_of_its_entity()
    {
        await DurableEntityRef<CounterCommand, CounterState, CounterEvent>("a").Ask(new Increment(2), AskCancellation());
        await DurableEntityRef<CounterCommand, CounterState, CounterEvent>("b").Ask(new Increment(5), AskCancellation());

        var replies = await Source.From(new[] { "a", "b" })
            .Via(DurableFlow.Ask(
                EntityRefs<CounterCommand>(),
                (string id) => (new EntityId(id), new GetCount()),
                parallelism: 2,
                Limit))
            .RunWith(Sink.Seq<(string Input, Answer<CountIs> Answer)>(), Materializer);

        Assert.Equal(["a: 2", "b: 5"], replies.Select(r => r.Answer switch
        {
            CountIs counted => $"{r.Input}: {counted.Count}",
            TimedOut => $"{r.Input}: timed out",
            Failed failed => $"{r.Input}: {failed.Error.Message}",
        }));
    }

    [Fact]
    public async Task Start_emits_while_the_workflow_still_runs_and_a_repeated_element_is_already_running()
    {
        HoldPrice();
        var started = await Source.From(new[] { "s1", "s1" })
            .Via(DurableFlow.Start(
                Run,
                (string id) => (new WorkflowId(id), new AwaitInvoice(id)),
                parallelism: 2,
                Limit))
            .RunWith(Sink.Seq<(string Input, Answer<StartResult<string>> Answer)>(), Materializer);

        // The price call never answers, so the checkout is still running when the stream is done.
        Assert.Equal(["started", "already running"], started.Select(s => Say(s.Answer)));
        Assert.Equal(WorkflowRunState.Running, (await Run("s1").GetStatusAsync(AskCancellation())).State);
    }

    [Fact]
    public async Task Notify_delivers_a_signal_to_a_running_workflow()
    {
        HoldPrice();
        await Run("n1").Start(new AwaitInvoice("n1"), AskCancellation());

        var delivered = await Source.From(new[] { "n1", "n2" })
            .Via(DurableFlow.Notify(
                Run,
                (string id) => (new WorkflowId(id), (AwaitInvoiceSignal)new AwaitVoid("stop", "operator"), "void"),
                parallelism: 2,
                Limit))
            .RunWith(Sink.Seq<(string Input, Answer<WorkflowSignalStatus> Answer)>(), Materializer);

        // "n1" runs, with its work in flight, so the signal is in the inbox. "n2" was never started.
        Assert.Equal(new[] { WorkflowSignalStatus.Accepted, WorkflowSignalStatus.NotStarted },
            delivered.Select(d => d.Answer.Value).Cast<WorkflowSignalStatus>());
    }

    /// <summary>One wait on the checkout "u1": for it to be running, or for it to be finished.</summary>
    private sealed record Wait(bool ForFinish);

    [Fact]
    public async Task Until_on_a_workflow_emits_when_the_state_shows_up_and_times_out_for_one_that_never_does()
    {
        HoldPrice();
        var workflow = Run("u1");
        await workflow.Start(new AwaitInvoice("u1"), AskCancellation());

        // The first wait never ends, because the price call stays open. It is first in the input and last in the output.
        var answers = await Source.From(new[] { new Wait(ForFinish: true), new Wait(ForFinish: false) })
            .Via(DurableFlow.Until(
                Run,
                (Wait _) => new WorkflowId("u1"),
                (wait, status) => wait.ForFinish
                    ? status.State == WorkflowRunState.Finished
                    : status.State == WorkflowRunState.Running,
                parallelism: 2,
                timeout: TimeSpan.FromMilliseconds(500)))
            .RunWith(Sink.Seq<(Wait Input, Answer<StateSnapshot<WorkflowRunStatus<string>>> Answer)>(), Materializer);

        Assert.Equal(["running: state", "finished: timed out"], answers.Select(a =>
            $"{(a.Input.ForFinish ? "finished" : "running")}: {a.Answer switch
            {
                StateSnapshot<WorkflowRunStatus<string>> => "state",
                TimedOut => "timed out",
                Failed failed => failed.Error.Message,
            }}"));

        // The workflow carries on. A missed deadline does not stop it.
        Assert.Equal(WorkflowRunState.Running, (await workflow.GetStatusAsync(AskCancellation())).State);
    }

    /// <summary>The children of the system guardian. A state watcher is one of them while it lives.</summary>
    private HashSet<ActorPath> SystemActors() =>
        ((ActorRefWithCell)((ExtendedActorSystem)Sys).SystemGuardian).Children.Select(c => c.Path).ToHashSet();

    [Fact]
    public async Task Watch_on_an_entity_gives_each_new_state_and_stopping_the_stream_ends_the_subscription()
    {
        var counter = DurableEntityRef<CounterCommand, CounterState, CounterEvent>("watched");
        await counter.GetStateAsync(AskCancellation());
        var before = SystemActors();

        var snapshots = Channel.CreateUnbounded<StateSnapshot<CounterState>>();
        var (stop, done) = DurableSource.Watch(counter)
            .ViaMaterialized(KillSwitches.Single<StateSnapshot<CounterState>>(), Keep.Right)
            .ToMaterialized(Sink.ForEach<StateSnapshot<CounterState>>(s => snapshots.Writer.TryWrite(s)), Keep.Both)
            .Run(Materializer);

        var current = await snapshots.Reader.ReadAsync(TestCancellation).AsTask().WaitAsync(Limit, TestCancellation);
        Assert.Equal(0, current.State.Count);

        // The watcher is a new actor now. It is the only one.
        Assert.Single(SystemActors().Except(before));

        await counter.Ask(new Increment(1), AskCancellation());
        var later = await snapshots.Reader.ReadAsync(TestCancellation).AsTask().WaitAsync(Limit, TestCancellation);
        Assert.Equal(1, later.State.Count);

        stop.Shutdown();
        await done.WaitAsync(Limit, TestCancellation);

        // The stream was reading when it stopped. The watcher must go away, not wait for the next state.
        await AwaitAssertAsync(
            () => Assert.Empty(SystemActors().Except(before)),
            Limit, cancellationToken: TestCancellation);
    }

    [Fact]
    public async Task Watch_on_a_workflow_completes_after_the_finished_snapshot()
    {
        var workflow = Run("watched");

        var watching = DurableSource.Watch(workflow)
            .RunWith(Sink.Seq<StateSnapshot<WorkflowRunStatus<string>>>(), Materializer);

        await workflow.Start(new AwaitInvoice("watched"), AskCancellation());

        await workflow.Signal(new AwaitVoid("complete", "operator"), "done", AskCancellation());

        var snapshots = await watching.WaitAsync(Limit, TestCancellation);
        Assert.Equal(WorkflowRunState.Finished, snapshots[^1].State.State);
        Assert.Equal("100/complete/operator", snapshots[^1].State.Outcome);
    }
}
