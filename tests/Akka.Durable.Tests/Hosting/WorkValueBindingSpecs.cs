using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Akka.Persistence.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using CounterContext = Akka.Durable.DecisionContext<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;
using CounterWork = Akka.Durable.Work<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;

namespace Akka.Durable.Tests.Hosting;

public sealed class WorkValueBindingSpecs
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_unbound_argument_or_context_refuses_the_entire_decision(bool context)
    {
        var definition = Counter.Definition with
        {
            Decide = (state, command, ctx) => command.Value is IncrementViaService request
                ? ctx.Persist(new Incremented(request.By)).Then(context
                    ? CounterWork.Call((Calculator service) => service.Add(request.By), with: new Unbound(request.By), Done)
                    : CounterWork.Call((Calculator service) => service.AddValue(new Unbound(request.By)), then: DoneWithoutContext))
                    .Reply(request, new Accepted())
                : Counter.Decide(state, command, ctx),
        };
        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDurableEntities();
                services.AddSingleton<Calculator>();
                services.AddAkka("work-value-binding", builder => builder
                    .WithStrictInMemoryJournal()
                    .WithCustomSerializer(CounterSerializer.CreateSerializerDetails)
                    .WithDurableEntity(definition));
            }).Build();
        var ct = TestContext.Current.CancellationToken;
        await host.StartAsync(ct);
        var entity = host.Services.GetRequiredService<IDurableEntityRefs<CounterCommand, CounterState, CounterEvent>>()
            .Get(new EntityId("unbound"));
        var before = await entity.GetStateAsync(ct);

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => entity.Ask(new IncrementViaService(3, false), ct));

        Assert.Contains(typeof(Unbound).FullName!, error.Message);
        Assert.Contains("WithCustomSerializer", error.Message);
        Assert.Equal(before, await entity.GetStateAsync(ct));
        Assert.Empty(await entity.GetPendingWorkAsync(ct));
        await host.StopAsync(ct);
    }

    private static Decision<CounterCommand, CounterEvent> Done(CounterState state, int answer, Unbound value, CounterContext ctx) =>
        ctx.Ignore();

    private static Decision<CounterCommand, CounterEvent> DoneWithoutContext(CounterState state, int answer, CounterContext ctx) =>
        ctx.Ignore();

    public sealed record Unbound(int Amount);

    public sealed class Calculator
    {
        public Task<int> Add(int value) => Task.FromResult(value);
        public Task<int> AddValue(Unbound value) => Task.FromResult(value.Amount);
    }
}
