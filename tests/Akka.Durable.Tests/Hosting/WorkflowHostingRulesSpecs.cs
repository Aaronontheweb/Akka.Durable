// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Actor;
using Akka.Cluster.Hosting;
using Akka.Durable.CrashHost;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Akka.Remote.Hosting;
using Akka.Persistence.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class WorkflowHostingRulesSpecs
{
    [Fact]
    public void A_workflow_name_cannot_be_registered_twice()
    {
        var builder = new AkkaConfigurationBuilder(new ServiceCollection(), "duplicate-workflow")
            .WithDurableWorkflow(CrashChild.Definition);
        var error = Assert.Throws<InvalidOperationException>(() => builder.WithDurableWorkflow(CrashChild.Definition));
        Assert.Contains("[crash-child] is registered twice", error.Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Two_workflows_with_the_same_protocol_use_distinct_names_and_refs(bool sharded)
    {
        var ct = TestContext.Current.CancellationToken;
        using var host = new HostBuilder().ConfigureServices(services => services.AddAkka("workflow-types", builder =>
        {
            if (sharded)
                builder.WithRemoting("localhost", 0).WithClustering().AddStartup((system, _) =>
                {
                    var cluster = Akka.Cluster.Cluster.Get(system);
                    cluster.Join(cluster.SelfAddress);
                });
            var mode = sharded ? new ShardedHosting() : null;
            builder.WithStrictInMemoryJournal().WithCustomSerializer(CrashSerializer.CreateSerializerDetails)
                .WithDurableWorkflow(CrashChild.Definition, mode).WithDurableWorkflow(Second.Definition, mode);
        })).Build();
        await host.StartAsync(ct);
        var system = host.Services.GetRequiredService<ActorSystem>();
        var id = new WorkflowId("same-id");
        var first = CrashChild.Definition.Ref(system, id);
        var error = Assert.Throws<InvalidOperationException>(() => Incompatible.Definition.Ref(system, id));
        Assert.Contains("crash-child", error.Message);
        Assert.Contains("different protocol", error.Message);
        var second = Second.Definition.Ref(system, id);
        await first.Start("first", ct);
        await second.Start("second", ct);
        await first.Signal(new Approve("accepted"), "vote", ct);
        Assert.Equal("accepted", await first.WaitForOutcome(ct));
        Assert.Equal("second", await second.WaitForOutcome(ct));
        await host.StopAsync(ct);
    }

    public sealed record PlainInput(int Value);
    public sealed record PlainResponse(int Value);
    public sealed record PlainStop;
    public readonly union PlainSignal(PlainStop);

    public sealed class Plain : Workflow<PlainInput, PlainSignal, PlainResponse>
    {
        public static readonly WorkflowType<PlainInput, PlainSignal, PlainResponse> Definition = Define<Plain>("plain");
        protected override async Durable<PlainResponse> Run(PlainInput input, WorkflowContext<PlainSignal> ctx) =>
            (await ctx.Wait()) switch { PlainStop => new PlainResponse(input.Value) };
    }

    [Fact]
    public async Task Workflow_types_without_a_serializer_fail_host_startup()
    {
        using var host = new HostBuilder().ConfigureServices(services =>
            services.AddAkka("workflow-serializer-requirement", builder => builder.WithDurableWorkflow(Plain.Definition))).Build();
        var ct = TestContext.Current.CancellationToken;
        var error = await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync(ct));
        Assert.Contains("Workflow [plain]", error.ToString());
        Assert.Contains(typeof(PlainInput).FullName!, error.ToString());
        Assert.Contains(typeof(PlainSignal).FullName!, error.ToString());
        Assert.Contains(typeof(PlainResponse).FullName!, error.ToString());
        await host.StopAsync(ct);
    }

    public sealed class OpenSignal : WorkflowBase<string, string, string>
    {
        public static readonly WorkflowType<string, string, string> Definition = DefineWorkflow<OpenSignal>("open-signal");
        protected override async Durable<string> Run(string input, WorkflowContext<string> ctx) => await ctx.Wait();
    }

    [Fact]
    public async Task The_CSharp_host_rejects_an_implementation_without_a_closed_signal_union()
    {
        using var host = new HostBuilder().ConfigureServices(services =>
            services.AddAkka("workflow-union-requirement", builder => builder.WithDurableWorkflow(OpenSignal.Definition))).Build();
        var ct = TestContext.Current.CancellationToken;
        var error = await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync(ct));
        Assert.Contains("Workflow [open-signal] needs a closed signal union", error.ToString());
        Assert.Contains(typeof(string).FullName!, error.ToString());
        await host.StopAsync(ct);
    }

    public sealed class Incompatible : Workflow<string, CrashSignal, int>
    {
        public static readonly WorkflowType<string, CrashSignal, int> Definition = Define<Incompatible>("crash-child");
        protected override async Durable<int> Run(string input, WorkflowContext<CrashSignal> ctx) =>
            (await ctx.Wait()) switch { Approve signal => signal.Value.Length };
    }

    public sealed class Second : Workflow<string, CrashSignal, string>
    {
        public static readonly WorkflowType<string, CrashSignal, string> Definition = Define<Second>("second-workflow");
        protected override Durable<string> Run(string input, WorkflowContext<CrashSignal> ctx)
        {
            var builder = DurableMethodBuilder<string>.Create();
            builder.SetResult(input);
            return builder.Task;
        }
    }
}
