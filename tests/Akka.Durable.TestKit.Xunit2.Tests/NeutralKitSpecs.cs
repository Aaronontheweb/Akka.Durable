using Akka.Durable.TestKit;
using Akka.Hosting;
using Akka.Serialization.V2;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Akka.Durable.TestKit.Xunit2.Tests;

public sealed class NeutralKitSpecs
{
    private sealed record Add(int Amount);
    private sealed record Added(int Amount);

    [AkkaSerializable(Manifest = "neutral-kit-add-v1")]
    internal sealed record Notify([property: AkkaField(0)] int Total);

    private static readonly EntityDefinition<int, Add, Added> Counter =
        new EntityDefinition<int, Add, Added>(new("neutral-counter"), _ => 0,
            (state, command, ctx) => ctx.Persist(new Added(command.Amount))
                .Then(Work.Issue(new Notify(state + command.Amount))),
            (state, added) => state + added.Amount,
        effects: effects => effects
            .Effect((EffectContext _, Notify notice) => Task.CompletedTask));

    [Fact]
    public void A_scenario_checks_events_and_shows_both_values_when_an_assertion_fails()
    {
        var decision = DeciderScenario.For(Counter).Given(new Added(10)).When(new Add(4));
        decision.ThenPersisted(new Added(4)).Issue(new Notify(14));

        var error = Assert.Throws<DurableTestException>(() => decision.ThenPersisted(new Added(99)));
        Assert.Contains("Added { Amount = 99 }", error.Message);
        Assert.Contains("Added { Amount = 4 }", error.Message);
    }

    [Fact]
    public void An_approved_effect_manifest_matches_the_surface_without_a_host()
    {
        var builder = new AkkaConfigurationBuilder(new ServiceCollection(), "neutral-kit").WithDurableEntity(Counter);
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Combine(directory.FullName, "durable.approved.txt");
            var signature = $"entity \"neutral-counter\" effect\t\"neutral-kit-add-v1\"\texplicit\t{typeof(Notify).FullName}\tanswer=-; gaveUp=-";
            File.WriteAllText(path, signature + "\n");

            DurableSurface.Verify(builder, path);
            Assert.False(File.Exists(path + ".received"));
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }
}
