using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Hosting;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Akka.Durable.Tests;

public sealed class DurableSurfaceSpecs
{
    [Fact]
    public void Discovery_lists_entity_effects_and_outcomes_and_keeps_workflow_rows()
    {
        var application = Builder().WithDurableEntity(Counter.Definition)
            .WithStepWorkflow(Fixtures.Campaigns.CampaignDelivery.Definition);
        var text = DurableSurface.Generate(application);
        Assert.Contains("entity \"counter\" effect	\"counter-compute-v1\"	explicit", text);
        Assert.Contains($"answer={typeof(CounterOutcome).FullName}; gaveUp={typeof(CounterOutcome).FullName}", text);
        Assert.Contains("step workflow	\"campaigns\"	explicit", text);
        Assert.Contains("step workflow \"campaigns\" step	\"campaign-invoice-v1\"	explicit", text);
        Assert.DoesNotContain("continuation	", text);
    }

    [Fact]
    public void A_step_payload_can_use_a_second_manifest_version()
    {
        using var directory = new Scratch();
        var approval = Path.Combine(directory.Path, "durable.approved.txt");
        var workflow = new StepWorkflow<TimedStep, NoMessage, NoMessage, CheckedRun>(
            new WorkflowName("approved-step"), steps => steps.Step<TimedStep>(final: true));
        var application = Builder().WithStepWorkflow(workflow);
        var surface = DurableSurface.Generate(application);
        Assert.Contains("step workflow \"approved-step\" step\t\"timed-step-v2\"\texplicit", surface);
        File.WriteAllText(approval, surface);

        DurableSurface.Verify(application, approval);
    }

    [Fact]
    public void An_effect_still_issued_by_the_entity_needs_its_registration_even_with_an_approved_baseline()
    {
        using var directory = new Scratch();
        var approval = Path.Combine(directory.Path, "durable.approved.txt");
        File.WriteAllText(approval, DurableSurface.Generate(Builder().WithDurableEntity(Counter.Definition)));
        var incomplete = Counter.Definition with { Effects = Counter.Definition.Effects.Remove(typeof(Compute)) };

        var error = Assert.Throws<DurableTestException>(() =>
            DurableSurface.Verify(Builder().WithDurableEntity(incomplete), approval));

        Assert.Contains("Add effects: e => e.Effect((EffectContext context, YourService service, Compute effect)", error.Message);
        Assert.DoesNotContain("retired:", error.Message);
    }

    [Fact]
    public void The_approval_allows_additions_and_reports_retired_effects_and_changed_outcomes()
    {
        using var directory = new Scratch();
        var approval = Path.Combine(directory.Path, "durable.approved.txt");
        var application = Builder().WithDurableEntity(Counter.Definition)
            .WithStepWorkflow(new StepWorkflow<Unversioned, NoMessage, NoMessage, Unversioned>(
                new WorkflowName("unversioned"), steps => steps.Step<Unversioned>(final: true)));
        var text = DurableSurface.Generate(application);
        var original = Assert.Single(text.Split('\n'), line =>
            line.StartsWith("entity \"counter\" effect	\"counter-compute-v1\"	", StringComparison.Ordinal));

        File.WriteAllLines(approval, [original]);
        DurableSurface.Verify(application, approval, requireExplicitNames: false);
        Assert.Equal(text, File.ReadAllText(approval + ".received"));

        var strict = Assert.Throws<DurableTestException>(() =>
            DurableSurface.Verify(application, approval));
        Assert.Contains("step Unversioned needs an explicit manifest ending in -v followed by a positive integer", strict.Message);

        var changed = original.Replace(typeof(CounterOutcome).FullName!, "OldAnswer", StringComparison.Ordinal);
        var removed = original.Replace("counter-compute-v1", "counter-removed-v1", StringComparison.Ordinal);
        File.WriteAllLines(approval, [changed, removed]);
        var error = Assert.Throws<DurableTestException>(() => DurableSurface.Verify(application, approval, requireExplicitNames: false));
        Assert.Contains("- " + changed, error.Message);
        Assert.Contains("- " + removed, error.Message);
        Assert.Contains("+ " + original, error.Message);
        var signature = changed.Split('\t')[4];
        Assert.Contains($"retired: \"counter-compute-v1\" {signature} # <reason>", error.Message);
        Assert.Contains($"retired: \"counter-removed-v1\" {removed.Split('\t')[4]} # <reason>", error.Message);
    }

    [Theory]
    [InlineData("operation\t\"read.v1\"\texplicit\tBilling.Read\tSystem.Int32()")]
    [InlineData("continuation\t\"surface.on-read\"\texplicit\tBilling.OnRead\tSystem.Int32()")]
    public void Copying_received_or_deleting_the_old_row_cannot_approve_a_break(string oldRow)
    {
        using var directory = new Scratch();
        var approved = Path.Combine(directory.Path, "durable.approved.txt");
        var previous = Path.Combine(directory.Path, "previous.approved.txt");
        var application = Builder().WithDurableEntity(Counter.Definition);
        var current = DurableSurface.Generate(application);
        File.WriteAllLines(previous, [oldRow]);
        File.WriteAllLines(approved, [oldRow]);

        var error = Assert.Throws<DurableTestException>(() => DurableSurface.Verify(application, approved, previous));
        Assert.Contains(oldRow, error.Message);
        var proposed = File.ReadAllText(approved + ".received");
        Assert.Contains(oldRow, proposed);
        File.WriteAllText(approved, proposed);
        Assert.Throws<DurableTestException>(() => DurableSurface.Verify(application, approved, previous));

        File.WriteAllText(approved, current);
        var deleted = Assert.Throws<DurableTestException>(() => DurableSurface.Verify(application, approved, previous));
        Assert.Contains("dropped a previous entry", deleted.Message);
        Assert.Contains(oldRow, deleted.Message);
        Assert.Contains($"retired: {oldRow.Split('\t')[1]} System.Int32() # <reason>", deleted.Message);
    }

    [Fact]
    public void An_approved_retirement_survives_new_entries_and_must_stay_in_the_file()
    {
        using var directory = new Scratch();
        var approved = Path.Combine(directory.Path, "durable.approved.txt");
        var previous = Path.Combine(directory.Path, "previous.approved.txt");
        var application = Builder().WithDurableEntity(Counter.Definition);
        const string retirement = "retired: \"billing read\" System.Int32() # Replaced after pending work drained.";
        File.WriteAllLines(previous, ["operation\t\"billing read\"\texplicit\tBilling.Read\tSystem.Int32()"]);
        File.WriteAllLines(approved, [retirement]);

        DurableSurface.Verify(application, approved, previous);
        Assert.Contains(retirement, File.ReadAllLines(approved + ".received"));

        File.WriteAllLines(previous, [retirement]);
        File.WriteAllText(approved, DurableSurface.Generate(application));
        var deleted = Assert.Throws<DurableTestException>(() => DurableSurface.Verify(application, approved, previous));
        Assert.Contains("dropped a previous retirement", deleted.Message);
        Assert.Contains(retirement, deleted.Message);
    }

    [Theory]
    [InlineData("retired: read.v1 System.Int32()")]
    [InlineData("retired: read.v1 System.Int32() #  ")]
    [InlineData("retired: read.v1 System.Int32() # <reason>")]
    public void A_retirement_needs_a_reason(string retirement)
    {
        using var directory = new Scratch();
        var approved = Path.Combine(directory.Path, "durable.approved.txt");
        File.WriteAllLines(approved, [retirement]);
        var application = Builder().WithDurableEntity(Counter.Definition);

        var error = Assert.Throws<DurableTestException>(() => DurableSurface.Verify(application, approved));
        Assert.Contains("non-empty reason", error.Message);
    }

    [Fact]
    public void A_retired_name_cannot_return_with_a_different_signature()
    {
        using var directory = new Scratch();
        var approved = Path.Combine(directory.Path, "durable.approved.txt");
        var application = Builder().WithDurableEntity(Counter.Definition);
        File.WriteAllText(approved, DurableSurface.Generate(application) +
            "retired: counter-compute-v1 System.Int32() # Replaced after pending work drained.\n");

        var error = Assert.Throws<DurableTestException>(() => DurableSurface.Verify(application, approved));
        Assert.Contains("Retired name 'counter-compute-v1' cannot be used with signature", error.Message);
    }

    private sealed record Unversioned;

    private static AkkaConfigurationBuilder Builder() => new(new ServiceCollection(), "durable-surface");

    private sealed class Scratch : IDisposable
    {
        public string Path { get; } = Directory.CreateTempSubdirectory().FullName;

        public void Dispose()
        {
            try
            {
                Directory.Delete(Path, recursive: true);
            }
            catch (Exception error) when (OperatingSystem.IsWindows() && error is IOException or UnauthorizedAccessException)
            {
            }
        }
    }
}
