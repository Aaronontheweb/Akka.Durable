using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Hosting;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Akka.Durable.Tests;

public sealed class DeciderDiagnosticsSpecs
{
    private sealed record UnnamedEffect(string Value);
    [Fact]
    public async Task A_bounded_effect_without_a_give_up_has_the_same_startup_and_scenario_error()
    {
        var definition = Counter.CreateDefinition(effects: effects => effects.Effect((EffectContext context, Gate gate, Noop _) => gate.WaitAsync(context.Token)));
        definition = definition with { Effects = definition.Effects.SetItem(typeof(Noop),
            definition.Effects[typeof(Noop)] with { Retry = Retry.Once }) };

        var error = Assert.Throws<InvalidOperationException>(() => DeciderScenario.For(definition));
        Assert.Contains("Effect<Noop> has a bounded policy", error.Message);
        Assert.Contains("Add gaveUp:", error.Message);
        var startup = await StartupProbe.Start(services => services.AddCounterServices(),
            builder => StartupProbe.HostCounter(builder, definition));
        Assert.Contains(error.Message, StartupProbe.Messages(startup));
    }

    [Theory]
    [InlineData("Decide issues the effect")]
    [InlineData("OnOutcome issues the effect")]
    public void A_scenario_checks_effect_registrations_before_running_a_decision(string origin)
    {
        var definition = origin == "Decide issues the effect"
            ? Counter.Definition with { Decide = (_, _, ctx) => ctx.Then(Work.Issue(new Unregistered("from command"))) }
            : Counter.Definition with
            {
                OnOutcome = (_, _, ctx) => ctx.Then(Work.Issue(new Unregistered("from outcome"))),
            };
        var error = Assert.Throws<InvalidOperationException>(() => DeciderScenario.For(definition));
        Assert.Contains("Entity [counter] has no effect handler for", error.Message);
        Assert.Contains("Add effects: e => e.Effect((EffectContext context, YourService service, Unregistered effect)", error.Message);
    }

    [Fact]
    public void A_scenario_checks_erased_effect_types_when_a_decision_issues_them()
    {
        var scenario = DeciderScenario.For(Counter.Definition);
        var error = Assert.Throws<InvalidOperationException>(() => scenario.When(new NoHandler()));
        Assert.Contains("Add effects: e => e.Effect((EffectContext context, YourService service, Unregistered effect)", error.Message);
    }

    [Fact]
    public void An_untyped_effect_parameter_is_rejected_at_definition_time()
    {
        var error = Assert.Throws<InvalidOperationException>(() => Counter.CreateDefinition(effects: effects => effects.Effect<ComputeService, object>((_, service, effect) => service.Fail())));

        Assert.Contains("Type the effect parameter in the handler lambda", error.Message);
    }

    [Fact]
    public void A_handler_that_takes_the_context_as_its_service_is_rejected_at_definition_time()
    {
        var error = Assert.Throws<InvalidOperationException>(() => Counter.CreateDefinition(effects: effects =>
            effects.Effect((EffectContext _, EffectContext context, Compute effect) => Task.CompletedTask)));

        Assert.Contains("takes EffectContext twice", error.Message);
        Assert.Contains("(EffectContext context, Compute effect) => ...", error.Message);
    }

    [Fact]
    public void Simulating_give_up_names_the_effect_and_mapping()
    {
        var scenario = DeciderScenario.For(Counter.Definition);
        var issued = scenario.When(new Announce("ready")).SingleEffect<Announcement>();

        var error = Assert.Throws<DurableTestException>(() => scenario.WhenWorkGaveUp(issued));
        Assert.Contains(typeof(Announcement).ToString(), error.Message);
        Assert.Contains("Add gaveUp:", error.Message);
    }

    [Fact]
    public async Task Strict_names_require_a_manifest_even_when_the_CLR_name_is_approved()
    {
        var definition = Counter.CreateDefinition(effects: effects => effects.Effect((EffectContext context, Gate gate, UnnamedEffect _) => gate.WaitAsync(context.Token)));
        var scenarioError = Assert.Throws<InvalidOperationException>(() => DeciderScenario.For(definition));
        Assert.Contains(typeof(UnnamedEffect).ToString(), scenarioError.Message);
        Assert.Contains("[AkkaSerializable(Manifest = \"name\")]", scenarioError.Message);
        DeciderScenario.For(definition, requireExplicitNames: false).When(new GetCount()).ThenNoWork();

        var startup = await StartupProbe.Start(services => services.AddCounterServices(), builder => builder
            .WithCustomSerializer(CounterSerializer.CreateSerializerDetails)
            .WithDurableEntity(definition));
        Assert.Contains(scenarioError.Message, StartupProbe.Messages(startup));

        var builder = new AkkaConfigurationBuilder(new ServiceCollection(), "unnamed-effect").WithDurableEntity(definition);
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var approved = Path.Combine(directory.FullName, "durable.approved.txt");
            var surface = DurableSurface.Generate(builder);
            Assert.Contains($"\"{typeof(UnnamedEffect).FullName}\"\tCLR", surface);
            File.WriteAllText(approved, surface);
            var surfaceError = Assert.Throws<DurableTestException>(() =>
                DurableSurface.Verify(builder, approved));
            Assert.Contains(scenarioError.Message, surfaceError.Message);
            Assert.DoesNotContain("retired:", surfaceError.Message);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public void Reply_assertions_show_the_expected_and_actual_values()
    {
        var request = new GetCount();
        var decision = DeciderScenario.For(Counter.Definition).Given(new Incremented(42)).When(request);
        var error = Assert.Throws<DurableTestException>(() => decision.ThenReplied(request, new CountIs(11)));

        Assert.Contains(new CountIs(11).ToString(), error.Message);
        Assert.Contains(new CountIs(42).ToString(), error.Message);
    }

    [Fact]
    public void Given_branches_the_scenario_and_reply_only_decisions_have_no_work_or_effects()
    {
        var request = new GetCount();
        var scenario = DeciderScenario.For(Counter.Definition).Given(new Incremented(2));
        var branch = scenario.Given(new Incremented(42));

        branch.When(request).ThenReplied(request, new CountIs(42)).ThenNoWork().ThenEffects();
        scenario.When(request).ThenReplied(request, new CountIs(2));
        Assert.Throws<DurableTestException>(() => scenario.When(new Announce("ready")).ThenNoWork());
    }
}
