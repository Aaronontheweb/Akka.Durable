using System.Diagnostics.CodeAnalysis;
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Hosting;
using Xunit;

namespace Akka.Durable.Tests;

public sealed class ReplyCommandSpecs
{
    [Fact]
    public void An_ask_passes_a_command_subtype_through_by_identity()
    {
        var request = new DerivedCommand(23);
        var target = Definition<BaseCommand>("hierarchy").At(new EntityId("entity"));
        var ask = Assert.IsType<StoredAsk>(target.Ask(request).Inspect());

        Assert.Same(request, ask.Command);
    }

    [Fact]
    public void An_ask_uses_the_public_case_constructor_of_a_CSharp_union()
    {
        var request = new UnionCase(23);
        var target = Definition<UnionCommand>("union").At(new EntityId("entity"));
        var ask = Assert.IsType<StoredAsk>(target.Ask(request).Inspect());

        Assert.Same(request, Assert.IsType<UnionCommand>(ask.Command).Value);
    }

    [Fact]
    public void An_ask_uses_the_public_static_factory_with_an_exact_case_parameter()
    {
        var request = new FactoryCase(23);
        var target = Definition<FactoryCommand>("factory").At(new EntityId("entity"));
        var ask = Assert.IsType<StoredAsk>(target.Ask(request).Inspect());

        Assert.Equal(23, Assert.IsType<FactoryCommand>(ask.Command).Value);
    }

    [Fact]
    public async Task Startup_lists_all_invalid_reply_cases_in_one_error()
    {
        var definition = Definition<BrokenCommand>("broken");
        var other = Definition<UnrelatedCommand>("unrelated");
        var scenario = Assert.Throws<InvalidOperationException>(() => DeciderScenario.For(definition));
        Assert.Contains(typeof(BrokenCommand).FullName!, scenario.Message);
        Assert.Contains(typeof(MissingCase).FullName!, scenario.Message);
        Assert.Contains("add a public constructor or public static factory", scenario.Message);
        Assert.Contains(typeof(AmbiguousCase).FullName!, scenario.Message);
        Assert.Contains(typeof(ConstructorAndFactoryCase).FullName!, scenario.Message);
        Assert.Contains("More than one conversion matches", scenario.Message);

        var failure = await StartupProbe.Start(_ => { },
            builder => builder.WithDurableEntity(definition).WithDurableEntity(other));
        var message = Assert.Single(StartupProbe.Messages(failure).Distinct(), message =>
            message.StartsWith("Durable entity reply command conversion failed.", StringComparison.Ordinal));
        Assert.StartsWith(scenario.Message, message);
        Assert.Contains(typeof(UnrelatedCase).FullName!, message);
    }

    [Fact]
    public void An_ask_names_the_case_and_protocol_when_conversion_is_missing()
    {
        var target = Definition<BrokenCommand>("broken").At(new EntityId("entity"));
        var failure = Assert.Throws<InvalidOperationException>(() => target.Ask(new MissingCase()));

        Assert.Contains(typeof(MissingCase).FullName!, failure.Message);
        Assert.Contains(typeof(BrokenCommand).FullName!, failure.Message);
        Assert.Contains("add a public constructor or public static factory", failure.Message);
    }

    private static EntityDefinition<int, TCommand, int> Definition<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand>(string name) =>
        new(new EntityTypeName(name), _ => 0, (_, _, ctx) => ctx.Ignore(), (state, _) => state);

    public abstract record BaseCommand;
    public sealed record DerivedCommand(int Value) : BaseCommand, IReplies<BaseCommand, int>;

    public readonly union UnionCommand(UnionCase);
    public sealed record UnionCase(int Value) : IReplies<UnionCommand, int>;

    public sealed record FactoryCase(int Value) : IReplies<FactoryCommand, int>;

    public sealed class FactoryCommand
    {
        private FactoryCommand(int value) => Value = value;

        public int Value { get; }
        public static FactoryCommand From(FactoryCase request) => new(request.Value);
        public static FactoryCommand From(object request) => throw new InvalidOperationException("Wrong overload.");
    }

    public sealed class BrokenCommand
    {
        private BrokenCommand() { }
        public BrokenCommand(ConstructorAndFactoryCase _) { }

        public static BrokenCommand First(AmbiguousCase _) => new();
        public static BrokenCommand Second(AmbiguousCase _) => new();
        public static BrokenCommand Wrap(ConstructorAndFactoryCase request) => new(request);
    }

    public sealed record MissingCase : IReplies<BrokenCommand, int>;
    public sealed record AmbiguousCase : IReplies<BrokenCommand, int>;
    public sealed record ConstructorAndFactoryCase : IReplies<BrokenCommand, int>;
    public sealed record UnrelatedCommand;
    public sealed record UnrelatedCase : IReplies<UnrelatedCommand, int>;
}
