using Akka.Durable.Tests.Fixtures;
using Microsoft.Extensions.DependencyInjection;
using Akka.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class WorkValueBindingSpecs
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_unbound_effect_or_non_command_answer_refuses_host_start(bool answer)
    {
        var definition = answer
            ? Counter.Definition.Effect((Calculator service, Noop _) => service.Add(2),
                answer: (_, value, _) => new UnboundAnswer(value))
            : Counter.Definition.Effect((Calculator service, UnboundEffect e) => service.Add(e.Amount));

        var failure = await StartupProbe.Start(services => services.AddSingleton<Calculator>(),
            builder => builder.WithCustomSerializer(CounterSerializer.CreateSerializerDetails).WithDurableEntity(definition));

        Assert.Contains(StartupProbe.Messages(failure), message => message.Contains(answer ? "Return a concrete command" : "WithCustomSerializer") &&
            message.Contains(answer ? nameof(UnboundAnswer) : nameof(UnboundEffect)));
    }

    public sealed record UnboundAnswer(int Amount);

    public sealed record UnboundEffect(int Amount);

    public sealed class Calculator
    {
        public Task<int> Add(int value) => Task.FromResult(value);
    }
}
