using Akka.Durable.TestKit;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class StepWorkflowStartupSpecs
{
    private static readonly WorkflowName Name = new("step-startup");

    [Fact]
    public void Building_a_step_requires_a_choice_between_enter_and_enterAll()
    {
        var error = Assert.Throws<ArgumentException>(() => new StepWorkflow<Checking, NoMessage, NoMessage, CheckedRun>(
            Name, steps: steps => steps.Step<Checking>(enter: Issue, enterAll: step => [Issue(step)], final: true)));
        Assert.Contains("Step<Checking> must pass only one of enter: and enterAll:.", error.Message);
    }

    [Fact]
    public void Building_a_step_rejects_both_wait_and_wakeAt()
    {
        var error = Assert.Throws<ArgumentException>(() => new StepWorkflow<Checking, NoMessage, NoMessage, CheckedRun>(
            Name, steps => steps.Step<Checking>(wait: _ => TimeSpan.Zero, wakeAt: _ => DateTimeOffset.UnixEpoch)));
        Assert.Contains("Step<Checking> must pass only one of wait: and wakeAt:.", error.Message);
    }

    [Theory]
    [InlineData("step-v2", true)]
    [InlineData("step-v100000000000000000000", true)]
    [InlineData("step-v0", false)]
    [InlineData("step-v-2", false)]
    [InlineData("step-v", false)]
    [InlineData("step-v2-extra", false)]
    [InlineData("step", false)]
    public void Manifest_requires_a_positive_integer_suffix(string manifest, bool valid) =>
        Assert.Equal(valid, StepEngine.HasVersionedManifest(manifest));

    [Theory]
    [InlineData("missing registration", "Step<Checking> issues CheckEffect. Add Effect for CheckEffect to effects:.")]
    [InlineData("missing service", "Work 'CheckEffect' requires service Akka.Durable.Tests.Hosting.StepCheckService.")]
    [InlineData("missing signal rule", "Step<Checking> needs Signal<Advance> or Ignore<Advance>.")]
    [InlineData("missing answer rule", "Step<Checking> needs Answer<Checked> or IgnoreAnswer<Checked> for CheckEffect.")]
    [InlineData("unreachable step", "Step<Pausing> is unreachable from the initial step Checking.")]
    [InlineData("no way out", "Step<Checking> has no way out. Add Go or Finish, or declare final: true.")]
    [InlineData("undeclared target step", "Step<Checking> goes to Pausing. Declare it with Step<Pausing>.")]
    [InlineData("duplicate step", "Step<Checking> is declared more than once.")]
    [InlineData("missing versioned manifest", "step OtherCheckEffect needs an explicit manifest ending in -v followed by a positive integer.")]
    [InlineData("wait without wake", "Step<Checking> must declare Wake with either wait: or wakeAt:.")]
    public async Task Host_start_names_each_invalid_step_definition(string testCase, string message)
    {
        using var host = testCase switch
        {
            "missing registration" => Host(new StepWorkflow<Checking, NoMessage, NoMessage, CheckedRun>(
                Name, steps: steps => steps.Step<Checking>(enter: Issue, final: true))),
            "missing service" => Host(WithWork(ignoreAnswer: true), registerService: false),
            "missing signal rule" => Host(new StepWorkflow<Checking, Advance, NoMessage, CheckedRun>(
                Name, steps: steps => steps.Step<Checking>(final: true))),
            "missing answer rule" => Host(WithWork(ignoreAnswer: false)),
            "unreachable step" => Host(new StepWorkflow<CheckStep, NoMessage, NoMessage, CheckedRun>(
                Name, steps: steps => steps.Step<Checking>(final: true).Step<Pausing>(final: true))),
            "no way out" => Host(WithoutExit(final: false)),
            "undeclared target step" => Host(new StepWorkflow<Checking, Advance, NoMessage, CheckedRun>(
                Name, steps: steps => steps.Step<Checking>(on: rules =>
                    rules.Signal<Advance>((step, _, ctx) => ctx.Go(new Pausing(step.Count)))))),
            "duplicate step" => Host(new StepWorkflow<Checking, NoMessage, NoMessage, CheckedRun>(
                Name, steps: steps => steps.Step<Checking>(final: true).Step<Checking>(final: true))),
            "missing versioned manifest" => Host(new StepWorkflow<OtherCheckEffect, NoMessage, NoMessage, CheckedRun>(
                Name, steps: steps => steps.Step<OtherCheckEffect>(final: true))),
            "wait without wake" => Host(new StepWorkflow<Checking, NoMessage, NoMessage, CheckedRun>(
                Name, steps: steps => steps.Step<Checking>(wait: _ => TimeSpan.FromHours(1), final: true))),
            _ => throw new ArgumentOutOfRangeException(nameof(testCase), testCase, "Unknown test case."),
        };
        var error = await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync(TestContext.Current.CancellationToken));
        Assert.Contains("Step workflow [step-startup] is invalid.", error.ToString());
        Assert.Contains(message, error.ToString());
    }

    [Fact]
    public async Task Final_true_allows_a_step_with_no_way_out()
    {
        using var host = Host(WithoutExit(final: true));
        await host.StartAsync(TestContext.Current.CancellationToken);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task A_guarded_local_rule_keeps_the_common_rules_target_reachable()
    {
        using var host = Host(new StepWorkflow<CheckStep, Advance, NoMessage, CheckedRun>(Name,
            steps: steps => steps.Step<Checking>(on: rules => rules.Signal<Advance>(
                    (_, _, ctx) => ctx.Ignore(), when: (step, _, _) => step.Count == 0))
                .Step<Pausing>(on: rules => rules.Ignore<Advance>(), final: true)
                .InEveryStep(rules => rules.Signal<Advance>((_, _, ctx) => ctx.Go(new Pausing(1))))));
        await host.StartAsync(TestContext.Current.CancellationToken);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    private static StepWorkflow<Checking, NoMessage, NoMessage, CheckedRun> WithoutExit(bool final) =>
        new(Name, steps: steps => steps.Step<Checking>(final: final));

    private static StepWorkflow<Checking, NoMessage, Checked, CheckedRun> WithWork(bool ignoreAnswer) =>
        new(Name,
            steps: steps => steps.Step<Checking>(enter: Issue,
                on: rules => ignoreAnswer ? rules.IgnoreAnswer<Checked>() : rules, final: true),
            effects: effects => effects.Effect(
                (EffectContext context, StepCheckService service, CheckEffect effect) => service.Check(effect, context.Delivery, context.Token),
                answer: (_, passed) => new Checked(passed)));

    private static WorkItem Issue(Checking step) => Work.Issue(new CheckEffect(step.Count));

    private static IHost Host<TStep, TSignal, TAnswer, TOutcome>(StepWorkflow<TStep, TSignal, TAnswer, TOutcome> workflow,
        bool registerService = true)
        where TStep : notnull where TSignal : notnull where TAnswer : notnull where TOutcome : notnull =>
        new HostBuilder().ConfigureServices(services =>
        {
            if (registerService) services.AddSingleton<StepCheckService>();
            services.AddAkka("step-startup", akka => akka.WithDurableEntityReminders()
                .WithCustomSerializer(StepCheckSerializer.CreateSerializerDetails).WithStepWorkflow(workflow));
        }).Build();
}
