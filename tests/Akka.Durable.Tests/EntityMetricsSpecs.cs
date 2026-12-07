using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Akka.Actor;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Akka.Reminders;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests;

// The untagged instruments measure all entities in this process.
[CollectionDefinition(nameof(EntityMetricsSpecs), DisableParallelization = true)]
public sealed class EntityMetricsCollection;

[Collection(nameof(EntityMetricsSpecs))]
public sealed class EntityMetricsSpecs(ITestOutputHelper output) : PersistenceTestKit(output: output)
{
    private const string RecoveryBackoff = "akka.durable.entity.recovery.backoff";
    private const string RecoveryFailures = "akka.durable.entity.recovery.failures";
    private const string WorkGiveUps = "akka.durable.entity.work.give_ups";
    private const string WorkAttemptsFailed = "akka.durable.entity.work.attempts_failed";

    protected override void ConfigureServices(HostBuilderContext context, IServiceCollection services) =>
        services.AddDurableEntities().AddDurableEntityRecoveryHealthCheck()
            .AddCounterServices().AddSingleton<Gate>().AddScoped<ScopedRecorder>();

    protected override void ConfigureAkka(AkkaConfigurationBuilder builder, IServiceProvider provider)
    {
        base.ConfigureAkka(builder, provider);
        builder.WithCustomSerializer(CounterSerializer.CreateSerializerDetails)
            .WithLocalReminders(reminders => reminders.WithResolver(system => new DurableEntityReminderResolver(system)))
            .WithDurableEntity(Counter.Definition);
    }

    [Fact]
    public async Task Failed_attempt_and_persisted_give_up_emit_counters_without_an_observer()
    {
        using var metrics = new Measurements();
        var ct = TestContext.Current.CancellationToken;
        var refs = Host.Services.GetRequiredService<IEntityRefs<CounterCommand>>();
        await refs.Get(new EntityId("metric-work")).Ask(new IncrementThenFail(1), ct);

        var failure = Assert.Single(metrics.For(WorkAttemptsFailed));
        Assert.IsType<Counter<long>>(failure.Instrument);
        Assert.Equal(1, failure.Value);
        Assert.Empty(failure.Tags);

        var gaveUp = Assert.Single(metrics.For(WorkGiveUps));
        Assert.IsType<Counter<long>>(gaveUp.Instrument);
        Assert.Equal(1, gaveUp.Value);
        Assert.Equal(Counter.TypeName.Value, gaveUp.Tags["entity.type"]);
        Assert.Equal($"{typeof(ComputeService).FullName}.{nameof(ComputeService.Fail)}", gaveUp.Tags["work.operation"]);
        Assert.Equal(2, gaveUp.Tags.Count);
    }

    [Fact]
    public async Task Failed_recovery_emits_a_counter_and_the_backoff_gauge_returns_to_zero_on_stop()
    {
        using var metrics = new Measurements();
        var ct = TestContext.Current.CancellationToken;
        var id = new EntityId("metric-recovery");
        var services = Host.Services;
        var clock = Sys.Scheduler;
        var writer = Sys.ActorOf(Props.Create(() =>
            new EntityActor<CounterState, CounterCommand, CounterEvent>(id, Counter.Definition, services, clock)));
        await writer.Ask<Accepted>((CounterCommand)new Increment(1), ct);
        Watch(writer);
        Sys.Stop(writer);
        await ExpectTerminatedAsync(writer, cancellationToken: ct);

        Assert.Equal(0, metrics.ReadGauge());
        var incompatible = Counter.Definition with { Evolve = (_, _) => throw new InvalidOperationException("Cannot replay the event.") };
        var recovery = new EntityActivation.RecoveryState();
        var props = Props.Create(() =>
            new EntityActor<CounterState, CounterCommand, CounterEvent>(id, incompatible, services, clock, recovery));
        var activation = Sys.ActorOf(Props.Create(() => new EntityActivation(props, id, Counter.TypeName, recovery)));

        await AwaitAssertAsync(() => Assert.Equal(1, metrics.ReadGauge()), cancellationToken: ct);
        Assert.All(metrics.For(RecoveryFailures), failure =>
        {
            Assert.IsType<Counter<long>>(failure.Instrument);
            Assert.Equal(1, failure.Value);
            var tag = Assert.Single(failure.Tags);
            Assert.Equal("entity.type", tag.Key);
            Assert.Equal(Counter.TypeName.Value, tag.Value);
        });
        Assert.NotEmpty(metrics.For(RecoveryFailures));

        var healthChecks = services.GetRequiredService<HealthCheckService>();
        await AwaitAssertAsync(async () =>
        {
            var health = (await healthChecks.CheckHealthAsync(ct)).Entries["akka-durable-entity-recovery"];
            Assert.Equal(HealthStatus.Unhealthy, health.Status);
            var entity = Assert.Single(Assert.IsAssignableFrom<IEnumerable<IReadOnlyDictionary<string, string>>>(health.Data["entities"]));
            Assert.Equal(Counter.TypeName.Value, entity["entityType"]);
            Assert.Equal(id.Value, entity["entityId"]);
            Assert.Equal("Cannot replay the event.", entity["error"]);
        }, cancellationToken: ct);

        Watch(activation);
        activation.Tell(StopEntity.Instance);
        await ExpectTerminatedAsync(activation, cancellationToken: ct);
        Assert.Equal(0, metrics.ReadGauge());
        Assert.Equal(HealthStatus.Healthy,
            (await healthChecks.CheckHealthAsync(ct)).Entries["akka-durable-entity-recovery"].Status);
    }

    private sealed record Measurement(Instrument Instrument, long Value, Dictionary<string, object?> Tags);

    private sealed class Measurements : IDisposable
    {
        private readonly ConcurrentQueue<Measurement> _recorded = new();
        private readonly MeterListener _listener = new();

        public Measurements()
        {
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == "Akka.Durable") listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
                _recorded.Enqueue(new Measurement(instrument, value, tags.ToArray().ToDictionary())));
            _listener.Start();
        }

        public IEnumerable<Measurement> For(string name) => _recorded.Where(metric => metric.Instrument.Name == name);

        public long ReadGauge()
        {
            _listener.RecordObservableInstruments();
            var measurement = For(RecoveryBackoff).Last();
            Assert.IsType<ObservableGauge<long>>(measurement.Instrument);
            return measurement.Value;
        }

        public void Dispose() => _listener.Dispose();
    }
}
