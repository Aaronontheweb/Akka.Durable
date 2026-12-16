using Akka.Durable.Tests.Fixtures;
using Microsoft.Extensions.DependencyInjection;
using Akka.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class WorkValueBindingSpecs
{
    [Fact]
    public async Task An_unbound_effect_refuses_host_start()
    {
        var definition = Counter.CreateDefinition(effects: effects => effects.Effect((EffectContext context, Calculator service, UnboundEffect e) => service.Add(e.Amount)));
        var failure = await StartupProbe.Start(services => services.AddCounterServices().AddSingleton<Calculator>(),
            builder => builder.WithCustomSerializer(CounterSerializer.CreateSerializerDetails).WithDurableEntity(definition, requireExplicitNames: false));

        Assert.Contains(StartupProbe.Messages(failure), message =>
            message.Contains("WithCustomSerializer") && message.Contains(nameof(UnboundEffect)));
    }

    public sealed record UnboundEffect(int Amount);

    public sealed class Calculator
    {
        public Task<int> Add(int value) => Task.FromResult(value);
    }
}
