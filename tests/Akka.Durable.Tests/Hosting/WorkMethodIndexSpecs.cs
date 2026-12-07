using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Akka.Persistence.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using CounterWork = Akka.Durable.Work<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;

namespace Akka.Durable.Tests.Hosting;

public sealed class WorkMethodIndexSpecs
{
    [Fact]
    public async Task A_stored_pin_resolves_in_a_new_host_after_the_service_and_method_move()
    {
        var call = (StoredCall)WorkRuntime.Store(CounterWork.Call((Original service) => service.Calculate(4)),
            DateTimeOffset.UnixEpoch, null);
        Assert.True(call.Method.IsPinned);
        Assert.Null(call.Method.DeclaringType);
        Assert.Null(call.Method.Assembly);

        using var host = HostWith(services => services.AddSingleton<Renamed>());
        var ct = TestContext.Current.CancellationToken;
        await host.StartAsync(ct);
        var index = WorkMethodIndex.For(host.Services.GetRequiredService<Akka.Actor.ActorSystem>());
        var resolved = WorkRuntime.Operation(call.Method, index);
        Assert.Equal(nameof(Renamed.Compute), resolved.Method.Name);
        Assert.Equal(typeof(Renamed), resolved.Service);
        await WorkRuntime.Call(call, index, host.Services, new WorkDelivery("move", 2), ct);
        Assert.Equal(4, host.Services.GetRequiredService<Renamed>().Value);
        await host.StopAsync(ct);
    }

    [Fact]
    public async Task A_reused_pin_with_changed_parameters_fails_before_dispatch()
    {
        var call = (StoredCall)WorkRuntime.Store(CounterWork.Call((Original service) => service.Calculate(4)),
            DateTimeOffset.UnixEpoch, null);
        using var host = HostWith(services => services.AddSingleton<Incompatible>());
        var ct = TestContext.Current.CancellationToken;
        await host.StartAsync(ct);
        var index = WorkMethodIndex.For(host.Services.GetRequiredService<Akka.Actor.ActorSystem>());

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            WorkRuntime.Call(call, index, host.Services, new WorkDelivery("move", 2), ct));

        Assert.Contains("pin 'move.calculate' has an incompatible signature", error.Message);
        await host.StopAsync(ct);
    }

    [Fact]
    public async Task Duplicate_pins_fail_during_startup_before_an_entity_receives_a_command()
    {
        using var host = HostWith(services => services.AddSingleton<Original>().AddSingleton<Renamed>());
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            host.StartAsync(TestContext.Current.CancellationToken));
        Assert.Contains("Durable pin 'move.calculate'", error.ToString());
        Assert.Contains(nameof(Original.Calculate), error.ToString());
        Assert.Contains(nameof(Renamed.Compute), error.ToString());
    }

    [Fact]
    public async Task Duplicate_workflow_service_pins_fail_at_startup_without_entity_registration()
    {
        using var host = new HostBuilder().ConfigureServices(services =>
        {
            services.AddSingleton<WorkflowHistorySpecs.OriginalPrice>().AddSingleton<WorkflowHistorySpecs.MovedPrice>();
            services.AddAkka("workflow-method-index", builder => builder.WithStrictInMemoryJournal()
                .WithCustomSerializer(AwaitInvoiceSerializer.CreateSerializerDetails)
                .WithDurableWorkflow(WorkflowHistorySpecs.Original.Definition));
        }).Build();

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            host.StartAsync(TestContext.Current.CancellationToken));
        Assert.Contains("Durable pin 'history.read'", error.ToString());
        Assert.Contains(nameof(WorkflowHistorySpecs.OriginalPrice.Read), error.ToString());
        Assert.Contains(nameof(WorkflowHistorySpecs.MovedPrice.Fetch), error.ToString());
    }

    private static IHost HostWith(Action<IServiceCollection> register) => new HostBuilder()
        .ConfigureServices(services =>
        {
            services.AddDurableEntities();
            register(services);
            services.AddAkka("method-index", builder => builder.WithStrictInMemoryJournal()
                .WithCustomSerializer(CounterSerializer.CreateSerializerDetails)
                .WithDurableEntity(Counter.Definition));
        }).Build();

    public sealed class Original
    {
        [Durable("move.calculate")]
        public Task Calculate(int value) => Task.CompletedTask;
    }

    public sealed class Renamed
    {
        public int Value { get; private set; }

        [Durable("move.calculate")]
        public Task Compute(int value)
        {
            Value = value;
            return Task.CompletedTask;
        }
    }

    public sealed class Incompatible
    {
        [Durable("move.calculate")]
        public Task Measure(long value) => throw new InvalidOperationException("This service must not be called.");
    }
}
