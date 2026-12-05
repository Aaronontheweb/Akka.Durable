using Akka.Actor;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Akka.Hosting.TestKit;
using Akka.Persistence.TestKit;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests;

public sealed class WorkRecoveryRefusedSpecs(ITestOutputHelper output) : PersistenceTestKit(output: output)
{
    protected override void ConfigureServices(HostBuilderContext context, IServiceCollection services) =>
        services.AddSingleton<Gate>().AddSingleton<EffectRecorder>().AddScoped<ScopedRecorder>().AddCounterServices();

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_missing_operation_or_continuation_stops_recovery_and_names_the_method(bool operation)
    {
        var ct = TestContext.Current.CancellationToken;
        var request = new IncrementViaService(3, false);
        var call = Assert.IsType<StoredCall>(WorkRuntime.Store(Counter.Compute(request), DateTimeOffset.UnixEpoch, null));
        const string missing = "removed.payment";
        var changed = operation
            ? call with { Method = call.Method with { Name = missing } }
            : call with { Options = call.Options with { Then = call.Options.Then! with { Name = missing } } };
        var id = new EntityId("refused");
        var writer = Sys.ActorOf(Props.Create(() => new JournalScript($"counter-{id.Value}")));
        writer.Tell(new JournalScript.Append([(CounterEvent)new ServiceIncrementStarted(request), changed]), TestActor);
        await ExpectMsgAsync<JournalScript.Done>(cancellationToken: ct);
        Watch(writer);
        Sys.Stop(writer);
        await ExpectTerminatedAsync(writer, cancellationToken: ct);

        var probe = CreateTestProbe();
        var props = Props.Create(() => new EntityActor<CounterState, CounterCommand, CounterEvent>(
            id, Counter.Definition, Host.Services, Sys.Scheduler));

        var logs = Sys.EventStream;
        logs.Subscribe(TestActor, typeof(Akka.Event.Error));
        Sys.ActorOf(Props.Create(() => new TestEntityParent(props, probe.Ref, stopOnFailure: true)));
        await probe.ExpectMsgAsync<EntityStopped>(cancellationToken: ct);
        await FishForMessageAsync(message => message is Akka.Event.Error error &&
            error.Cause?.ToString().Contains(missing, StringComparison.Ordinal) == true, cancellationToken: ct);
        Assert.Empty(Host.Services.GetRequiredService<EffectRecorder>().Entries);
    }
}
