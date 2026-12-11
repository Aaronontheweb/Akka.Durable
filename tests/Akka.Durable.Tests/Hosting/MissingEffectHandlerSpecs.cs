// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using System.Collections.Concurrent;
using Akka.Actor;
using Akka.Durable.Tests.Fixtures;
using Akka.Event;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

/// <summary>Keeps the warnings and errors the actor system logs, so a spec can read them whole.</summary>
internal sealed class LogSink : ReceiveActor
{
    public LogSink(ConcurrentQueue<LogEvent> sink) => Receive<LogEvent>(sink.Enqueue);
}

internal static class LogCollector
{
    public static ConcurrentQueue<LogEvent> Attach(ActorSystem system)
    {
        var sink = new ConcurrentQueue<LogEvent>();
        var collector = system.ActorOf(Props.Create(() => new LogSink(sink)));
        system.EventStream.Subscribe(collector, typeof(Warning));
        system.EventStream.Subscribe(collector, typeof(Error));
        return sink;
    }

    public static string Text(LogEvent e) => $"{e.Message} {e.Cause}";
}

/// <summary>
/// An effect with no registered handler is a deployment mistake: it is logged at error level, with the effect's
/// type and the interface to register but never the effect's contents. A handler that throws is a different case.
/// </summary>
public sealed class WorkflowMissingServiceSpecs(ITestOutputHelper output) : Akka.Durable.TestKit.DurableEntityTestKit(output)
{
    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        builder.WithCustomSerializer(AwaitInvoiceSerializer.CreateSerializerDetails).WithDurableWorkflow(AwaitPriceV1.Definition);

    [Fact]
    public async Task A_missing_service_names_the_dependency_before_recording_the_start()
    {
        var run = AwaitPriceV1.Definition.Ref(Sys, new WorkflowId("missing-price"));
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => run.Start(new AwaitInvoice("test"), AskCancellation()));
        Assert.Contains(nameof(IAwaitPrice), error.Message);
        Assert.Equal(WorkflowRunState.NotStarted, (await run.GetStatusAsync(AskCancellation())).State);
    }
}

public abstract class EntityMissingHandlerLogSpecs(ITestOutputHelper output) : CounterHostingSpec(output)
{
    private const string Secret = "note-5b1e77d0";

    // Unregistered has no handler. Explode has one, and it throws.
    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services) =>
        base.ConfigureTestServices(context, services);

    [Fact]
    public async Task Every_missing_handler_is_logged_as_an_error_without_the_effects_contents()
    {
        var log = LogCollector.Attach(Sys);

        CounterRef("m1").Tell(new CounterCommand(new NoHandler(Secret)));
        CounterRef("m1").Tell(new CounterCommand(new NoHandler(Secret)));

        // One entry for each occurrence names the effect type, the interface to register and the entity.
        await AwaitAssertAsync(() => Assert.True(log.Count(e => e is Error
            && LogCollector.Text(e) is var text && text.Contains(nameof(Unregistered)) && text.Contains("Add effects:") && text.Contains("counter")
            && text.Contains("m1")) >= 2), cancellationToken: TestCancellation);

        Assert.DoesNotContain(log, e => LogCollector.Text(e).Contains(Secret));
    }

    [Fact]
    public async Task A_handler_that_throws_is_logged_as_a_warning_and_not_as_a_missing_handler()
    {
        var log = LogCollector.Attach(Sys);

        await CounterRef("m2").Ask(new ExplodeLater(), AskCancellation());

        await AwaitAssertAsync(() => Assert.Contains(log, e => e is Warning && LogCollector.Text(e).Contains("boom")),
            cancellationToken: TestCancellation);
        Assert.DoesNotContain(log, e => e is Error);
        Assert.DoesNotContain(log, e => LogCollector.Text(e).Contains("No effect handler", StringComparison.OrdinalIgnoreCase));
    }
}

public sealed class LocalEntityMissingHandlerLogSpecs(ITestOutputHelper output) : EntityMissingHandlerLogSpecs(output)
{
    protected override ShardedHosting? Sharding => null;
}

public sealed class ShardedEntityMissingHandlerLogSpecs(ITestOutputHelper output) : EntityMissingHandlerLogSpecs(output)
{
    protected override ShardedHosting? Sharding => new();

    protected override void ConfigureCluster(AkkaConfigurationBuilder builder) => ConfigureSingleNodeCluster(builder);
}
