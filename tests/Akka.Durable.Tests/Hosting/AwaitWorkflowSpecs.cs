using Akka.Actor;
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Akka.Serialization;
using Akka.Serialization.V2;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class AwaitWorkflowSpecs(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    private static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(2);

    private static readonly AwaitWorkflow<AwaitTestInput, AwaitTestCheckpoint, AwaitTestSignal, AwaitTestOutcome> Workflow =
        new(new WorkflowTypeName("await-workflow-test"),
            _ => new AwaitTestCheckpoint(Pass: 1), Run, _ => new EndAwait(-1),
            onSignal: (_, _, signal) => signal switch
            {
                AddAwait => new StayTransition(),
                EndAwait end => new FinishTransition<AwaitTestOutcome>(new(end.Result)),
            });

    protected override bool VerifyMessageSerialization => true;

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services) => services
        .AddSingleton<Calculator>().AddSingleton<EffectRecorder>().AddScoped<ScopedCalculator>()
        .AddEffectHandler<Calculate, RailwayCommand, CalculateHandler>();

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) => builder
        .WithCustomSerializer(AwaitTestSerializer.CreateSerializerDetails)
        .WithCustomSerializer(RailwaySerializer.CreateSerializerDetails)
        .WithDurableWorkflow(Workflow).WithDurableEntity(Railway.Definition);

    private IWorkflowRef<AwaitTestInput, AwaitWorkflowState, AwaitWorkflowFact, AwaitTestOutcome> Ref =>
        WorkflowRef<AwaitTestInput, AwaitWorkflowState, AwaitWorkflowFact, AwaitTestOutcome>("w1");

    private static async Task<Transition<AwaitTestCheckpoint, AwaitTestOutcome>> Run(
        AwaitTestCheckpoint checkpoint,
        WorkflowAwaitContext<AwaitTestInput, AwaitTestCheckpoint, AwaitTestSignal, AwaitTestOutcome> flow)
    {
        var entity = new EntityId(flow.Id.Value);
        if (checkpoint.Pass == 2)
        {
            var second = await flow.Ask(entity, new Adjust(8));
            return flow.Next(new(3, checkpoint.Total + Total(second)));
        }

        if (checkpoint.Pass == 3)
            return (await flow.Receive()) switch
            {
                AddAwait add => flow.Next(checkpoint with { Total = checkpoint.Total + add.Amount }),
                EndAwait end => flow.Finish(new(checkpoint.Total + end.Result)),
            };

        var first = await flow.Ask(entity, new Adjust(4));
        if (flow.Input.Retry && first.Value is WorkflowUnanswered unanswered)
        {
            var deadline = unanswered.ObservedAt + RetryDelay;
            if (flow.Input.TimedReceive)
            {
                Transition<AwaitTestCheckpoint, AwaitTestOutcome>? turn = (await flow.ReceiveUntil(deadline)) switch
                {
                    WorkflowReceiveElapsed => (Transition<AwaitTestCheckpoint, AwaitTestOutcome>?)null,
                    WorkflowSignalReceived<AwaitTestSignal> signal => signal.Signal switch
                    {
                        AddAwait add => flow.Next(new(3, add.Amount)),
                        EndAwait end => flow.Finish(new(end.Result)),
                    },
                };
                if (turn is { } decision) return decision;
            }
            else
                await flow.DelayUntil(deadline);

            first = await flow.Ask(entity, new Adjust(4));
        }

        var applied = Total(first);
        if (flow.Input.FinishOnReply) return flow.Finish(new(applied));
        if (flow.Input.SecondAsk) return flow.Next(new(2, applied));

        return (await flow.Receive()) switch
        {
            AddAwait add => flow.Next(new(3, applied + add.Amount)),
            EndAwait end => flow.Finish(new(applied + end.Result)),
        };
    }

    private static int Total(WorkflowAskResult<AdjustmentReply> answer) => answer switch
    {
        WorkflowReplied<AdjustmentReply> reply => reply.Reply switch
        {
            Adjusted adjusted => adjusted.Count,
            AdjustmentRejected => 0,
        },
        WorkflowUnanswered unknown => -100 - (int)unknown.Reason,
    };

    [Fact]
    public async Task A_held_signal_replaces_the_finish_from_an_ask_reply()
    {
        var first = HoldAdjustment(4);
        await Ref.Start(new AwaitTestInput(FinishOnReply: true), AskCancellation());
        await first.Issued.WaitAsync(AskCancellation());
        Assert.IsType<Held>((await Notify(new EndAwait(17))).Value);
        Assert.IsType<Held>((await Notify(new AddAwait(100))).Value);

        first.Reply.SetResult(4);

        Assert.Equal(new AwaitTestOutcome(17), await Ref.WaitForOutcome(AskCancellation()));
        Assert.Equal(1, Calls);
    }

    [Fact]
    public async Task The_recorded_reply_survives_restart_and_is_discarded_at_the_next_checkpoint()
    {
        await Ref.Start(new AwaitTestInput(FinishOnReply: false), AskCancellation());
        await Ref.WaitForStateAsync(
            status => status.Value is WorkflowRunning<AwaitWorkflowState> { State.CompletedCount: 1 },
            AskCancellation());

        await RestartWorkflow();
        Assert.IsType<Delivered>((await Notify(new AddAwait(3))).Value);

        var snapshot = await Ref.GetStateAsync(AskCancellation());
        var running = Assert.IsType<WorkflowRunning<AwaitWorkflowState>>(snapshot.State.Value);
        Assert.Equal(new AwaitTestCheckpoint(3, 7), Workflow.Checkpoint(running.State));
        Assert.Equal(0, running.State.CompletedCount);
        Assert.IsType<Delivered>((await Notify(new EndAwait(2))).Value);
        Assert.Equal(new AwaitTestOutcome(9), await Ref.WaitForOutcome(AskCancellation()));
        Assert.Equal(1, Calls);
    }

    [Fact]
    public async Task Signals_keep_arrival_order_across_a_checkpoint_and_an_interrupted_ask()
    {
        var first = HoldAdjustment(4);
        var second = HoldAdjustment(8);
        await Ref.Start(new AwaitTestInput(FinishOnReply: false, SecondAsk: true), AskCancellation());
        await first.Issued.WaitAsync(AskCancellation());
        Assert.IsType<Held>((await Notify(new AddAwait(3))).Value);
        Assert.IsType<Held>((await Notify(new EndAwait(7))).Value);
        Assert.IsType<Held>((await Notify(new AddAwait(100))).Value);
        first.Reply.SetResult(4);

        await second.Issued.WaitAsync(AskCancellation());
        var snapshot = await Ref.GetStateAsync(AskCancellation());
        var running = Assert.IsType<WorkflowRunning<AwaitWorkflowState>>(snapshot.State.Value);
        Assert.Equal(new AwaitTestCheckpoint(2, 4), Workflow.Checkpoint(running.State));
        Assert.Equal(3, running.State.QueuedSignalCount);

        await RestartWorkflow();

        var interrupted = -100 - (int)GaveUpReason.Interrupted;
        Assert.Equal(new AwaitTestOutcome(4 + interrupted + 3 + 7), await Ref.WaitForOutcome(AskCancellation()));
        second.Reply.SetResult(8);
        await AwaitAssertAsync(async () =>
        {
            var entity = DurableEntityRef<RailwayCommand, RailwayState, RailwayEvent>("w1");
            Assert.Equal(12, (await entity.GetStateAsync(AskCancellation())).State.Count);
        }, cancellationToken: TestCancellation);
        Assert.Equal(2, Calls);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_timed_receive_prefers_a_held_signal_and_retries_when_the_deadline_wins(bool holdSignal)
    {
        var first = HoldAdjustment(4);
        await Ref.Start(new AwaitTestInput(FinishOnReply: true, Retry: true, TimedReceive: true), AskCancellation());
        await first.Issued.WaitAsync(AskCancellation());
        if (holdSignal)
            Assert.IsType<Held>((await Notify(new EndAwait(17))).Value);

        await RestartWorkflow();
        first.Reply.SetResult(4);

        var outcome = await Ref.WaitForOutcome(AskCancellation());
        if (holdSignal)
            Assert.Equal(17, outcome.Result);
        else
            Assert.Contains(outcome.Result, new[] { 4, 8 });
        Assert.Equal(holdSignal ? 1 : 2, Calls);
    }

    [Fact]
    public void An_accepted_signal_does_not_move_the_deadline_of_an_explicit_retry()
    {
        var definition = Workflow.Definition;
        var input = new AwaitTestInput(FinishOnReply: false, Retry: true);
        var id = new WorkflowId("w1");
        var observedAt = DateTimeOffset.UnixEpoch;
        var start = definition.Start(input);
        var interrupted = definition.GaveUp(new WorkGaveUp(new Adjust(4), GaveUpReason.Interrupted));
        var waiting = Move(definition.Decide(start, interrupted, DecisionAt(observedAt)));

        var signalAt = observedAt.AddSeconds(1);
        var queued = Move(definition.Decide(waiting, Workflow.Signal(new AddAwait(3)), DecisionAt(signalAt)));
        var delay = Assert.IsType<TimerWork<AwaitWorkflowFact>>(
            Assert.Single(definition.Work(queued, new WorkContext<AwaitTestInput, AwaitWorkflowFact>(id, input, signalAt)).Items));
        Assert.Equal(observedAt + RetryDelay, delay.Due);
        Assert.Equal(1, queued.QueuedSignalCount);

        var retry = Move(definition.Decide(queued, delay.Fact, DecisionAt(delay.Due)));
        var work = definition.Work(retry, new WorkContext<AwaitTestInput, AwaitWorkflowFact>(id, input, delay.Due));
        var issued = Assert.IsType<ExecuteWork<AwaitWorkflowFact>>(Assert.Single(work.Items));
        Assert.Equal(new Adjust(4), Assert.IsType<SendEffect>(issued.Effect).Command);
        Assert.Equal(1, retry.QueuedSignalCount);

        DecideContext<AwaitTestInput, AwaitWorkflowState, AwaitTestOutcome> DecisionAt(DateTimeOffset at) =>
            new(id, input, at, at);

        static AwaitWorkflowState Move(Transition<AwaitWorkflowState, AwaitTestOutcome> turn) =>
            Assert.IsType<NextTransition<AwaitWorkflowState>>(turn.Value).State;
    }

    private Task<DeliveryResult<AwaitTestOutcome>> Notify(AwaitTestSignal signal) =>
        Workflow.Get(Host.Services, new WorkflowId("w1")).Notify(signal, AskCancellation());

    private int Calls => Host.Services.GetRequiredService<EffectRecorder>().Entries.Count(
        e => e.StartsWith("calculate:", StringComparison.Ordinal));

    private (Task Issued, TaskCompletionSource<int> Reply) HoldAdjustment(int by)
    {
        var issued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var calculator = Host.Services.GetRequiredService<Calculator>();
        var other = calculator.Calculate;
        calculator.Calculate = (value, ct) =>
        {
            if (value != by) return other(value, ct);
            issued.TrySetResult();
            return gate.Task.WaitAsync(ct);
        };

        return (issued.Task, gate);
    }

    private async Task RestartWorkflow()
    {
        var type = new EntityTypeName(Workflow.Definition.TypeName.Value);
        var actor = await Sys.ActorSelection($"/user/{LocalEntityHost.ActorName(type)}/w1")
            .ResolveOne(TimeSpan.FromSeconds(5), TestCancellation);
        Watch(actor);
        actor.Tell(PoisonPill.Instance);
        await ExpectTerminatedAsync(actor, cancellationToken: TestCancellation);

        await AwaitAssertAsync(() => Ref.GetStateAsync(AskCancellation(TimeSpan.FromMilliseconds(500))),
            cancellationToken: TestCancellation);
    }
}

public interface IAwaitTestProtocol;

[AkkaSerializable(Manifest = "test-await-input-v1")]
public sealed record AwaitTestInput(
    [property: AkkaField(0)] bool FinishOnReply,
    [property: AkkaField(1)] bool SecondAsk = false,
    [property: AkkaField(2)] bool Retry = false,
    [property: AkkaField(3)] bool TimedReceive = false) : IAwaitTestProtocol;

[AkkaSerializable(Manifest = "test-await-checkpoint-v1")]
public sealed record AwaitTestCheckpoint(
    [property: AkkaField(0)] int Pass, [property: AkkaField(1)] int Total = 0) : IAwaitTestProtocol;

[AkkaSerializable(Manifest = "test-await-add-v1")]
public sealed record AddAwait([property: AkkaField(0)] int Amount) : IAwaitTestProtocol;

[AkkaSerializable(Manifest = "test-await-end-v1")]
public sealed record EndAwait([property: AkkaField(0)] int Result) : IAwaitTestProtocol;

[AkkaSerializable(Manifest = "test-await-signal-v1")]
public readonly union AwaitTestSignal(AddAwait, EndAwait) : IAwaitTestProtocol;

[AkkaSerializable(Manifest = "test-await-outcome-v1")]
public sealed record AwaitTestOutcome([property: AkkaField(0)] int Result) : IAwaitTestProtocol;

[AkkaSerializer<IAwaitTestProtocol>("await-workflow-test", 22665)]
public sealed partial class AwaitTestSerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}
