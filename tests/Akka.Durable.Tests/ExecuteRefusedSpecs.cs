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

    [Fact]
    public async Task An_unregistered_effect_refuses_recovery_and_names_the_record()
    {
        var ct = TestContext.Current.CancellationToken;
        var request = new IncrementViaService(3, false);
        const string missing = nameof(Unregistered);
        var changed = new StoredEffect(new Unregistered("refused"), new StoredWorkOptions(DateTimeOffset.UnixEpoch));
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
