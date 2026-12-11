// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Actor;
using Akka.Cluster.Hosting;
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Fixtures.Bumps;
using Akka.Hosting;
using Akka.Remote.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

/// <summary>Hosts the bump workflow "w1" and the railway it sends to. The counter's entity type is not hosted.</summary>
public abstract class BumpWorkflowKit(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    private readonly TaskCompletionSource _called = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

    protected virtual bool Sharded => false;
    protected virtual WorkflowType<BumpInput, BumpFact, Ended> Definition => Bump.Definition;

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services) => services
        .AddSingleton<Calculator>().AddSingleton<EffectRecorder>().AddScoped<ScopedCalculator>();

    protected sealed override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider)
    {
        if (Sharded)
            builder.WithRemoting("localhost", 0).WithClustering().AddStartup((system, _) =>
                Akka.Cluster.Cluster.Get(system).Join(Akka.Cluster.Cluster.Get(system).SelfAddress));

        var sharding = Sharded ? new ShardedHosting() : null;
        builder.WithCustomSerializer(BumpSerializer.CreateSerializerDetails).WithCustomSerializer(RailwaySerializer.CreateSerializerDetails)
            .WithDurableWorkflow(Definition, sharding).WithDurableEntity(Railway.Definition, sharding);
    }

    // The railway's service. The railway calls it once for each Adjust it receives.
    protected Calculator Calculator => Host.Services.GetRequiredService<Calculator>();
    protected int Calls => Host.Services.GetRequiredService<EffectRecorder>().Entries.Count(e => e.StartsWith("calculate:"));
    protected WorkflowRunRef<BumpInput, BumpFact, Ended> W1 => WorkflowRun(Definition, "w1");

    /// <summary>Starts w1 with a railway service that answers only on <see cref="Release"/>, and waits until it is called.</summary>
    protected async Task StartGated(Plan plan)
    {
        Calculator.Calculate = async (value, ct) =>
        {
            _called.TrySetResult();
            await _release.Task.WaitAsync(ct);
            return value;
        };
        await W1.Start(new BumpInput(5, plan), AskCancellation());
        await _called.Task.WaitAsync(TestCancellation);
    }

    protected void Release() => _release.TrySetResult();
    protected Task<WorkflowSignalStatus> Notify(BumpFact signal, string id) => W1.Signal(signal, id, AskCancellation());

    /// <summary>Kills w1's actor and waits until a new one, which has to recover, answers.</summary>
    protected async Task RestartWorkflow()
    {
        var type = new EntityTypeName(Definition.Name.Value);
        var actor = await Sys.ActorSelection(Sharded ? $"/system/sharding/{type.Value}/*/w1" : $"/user/{LocalEntityHost.ActorName(type)}/w1")
            .ResolveOne(TimeSpan.FromSeconds(5), TestCancellation);
        Watch(actor);
        actor.Tell(PoisonPill.Instance);
        await ExpectTerminatedAsync(actor, cancellationToken: TestCancellation);
        // A message sent before the host sees the stop is lost, so ask with a short limit until a new actor answers.
        await AwaitAssertAsync(() => W1.GetStatusAsync(AskCancellation(TimeSpan.FromMilliseconds(500))),
            TimeSpan.FromSeconds(15), cancellationToken: TestCancellation);
    }
}

public abstract class WorkflowSendSpecs(ITestOutputHelper output) : BumpWorkflowKit(output)
{
    [Theory]
    [InlineData(Plan.Send, 5, null, 5, 1)]
    [InlineData(Plan.Send, -3, "negative result", 0, 1)]
    [InlineData(Plan.Twice, 5, null, 10, 2)]
    public async Task Typed_asks_deliver_the_entity_reply_at_their_workflow_positions(Plan plan, int by, string? rejection,
        int count, int calls)
    {
        await W1.Start(new BumpInput(by, plan), AskCancellation());
        var result = await W1.WaitForOutcome(AskCancellation());
        if (rejection is null) Assert.Equal(new BumpAdjusted(count), result.Last.Value);
        else Assert.Equal(new BumpRejected(rejection), result.Last.Value);
        Assert.Equal(calls, Calls);
        Assert.Equal(calls, (await W1.GetStatusAsync(AskCancellation())).History.Count(step => step.Key.Kind == "Ask"));
    }

    [Fact]
    public async Task An_unhosted_entity_is_named_before_the_first_start_is_accepted()
    {
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => W1.Start(new BumpInput(5, Plan.Unhosted), AskCancellation()));
        Assert.Contains("counter", failure.Message);
        Assert.Contains("WithDurableEntity", failure.Message);
        Assert.Equal(0, Calls);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Signals_queued_during_an_ask_are_consumed_in_order_after_its_answer(bool restartAfterReply)
    {
        await StartGated(Plan.Stay);
        Assert.Equal(WorkflowSignalStatus.Accepted, await Notify(new BumpNoted("first"), "first"));
        Assert.Empty((await W1.GetStatusAsync(AskCancellation())).ConsumedSignals);
        Release();
        await W1.WaitForStatusAsync(status => status.History.Length == 2, AskCancellation());
        if (restartAfterReply) await RestartWorkflow();
        Assert.Equal(WorkflowSignalStatus.Accepted, await Notify(new BumpNoted("end: second"), "second"));
        Assert.Equal(new BumpAdjusted(5), (await W1.WaitForOutcome(AskCancellation())).Last.Value);
        Assert.Equal(["Ask", "Wait", "Wait"], (await W1.GetStatusAsync(AskCancellation())).History.Select(step => step.Key.Kind));
        Assert.Equal(["first", "second"], (await W1.GetStatusAsync(AskCancellation())).ConsumedSignals);
        Assert.Equal(1, Calls);
    }
}

public sealed class WorkflowSendLocalSpecs(ITestOutputHelper output) : WorkflowSendSpecs(output);
public sealed class WorkflowSendShardedSpecs(ITestOutputHelper output) : WorkflowSendSpecs(output)
{
    protected override bool Sharded => true;
}
