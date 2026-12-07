using System.Linq.Expressions;
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Hosting;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using CounterWork = Akka.Durable.Work<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;
using CounterDecision = Akka.Durable.Decision<Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;
using CounterContext = Akka.Durable.DecisionContext<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;

namespace Akka.Durable.Tests;

public sealed class DurableSurfaceSpecs
{
    [Fact]
    public void Discovery_reads_the_expression_body_and_named_continuations_without_running_them()
    {
        var application = Builder().WithDurableEntity(Counter.Definition with { Decide = Decide })
            .WithDurableWorkflow(WorkflowHistorySpecs.Original.Definition);
        var text = DurableSurface.Generate(application);
        Assert.Contains($"operation\t\"{typeof(Service).FullName}.Read\"\tCLR", text);
        Assert.Contains("continuation\t\"surface.on-read\"\texplicit", text);
        Assert.Contains($"operation\t\"{typeof(Service).FullName}.ReadCached\"\tCLR", text);
        Assert.Contains("workflow\t\"history-test\"\texplicit", text);
        Assert.Contains("workflow \"history-test\" operation\t\"history.read\"\texplicit", text);
        Assert.Contains("unresolved: " + typeof(DurableSurfaceSpecs).FullName + ".Decide call site", text);
        Assert.DoesNotContain("operation\t\"" + typeof(Service).FullName + ".Argument", text);
        Assert.DoesNotContain("unresolved: " + typeof(WorkflowHistorySpecs.Original).FullName, text);
    }

    [Fact]
    public void The_approval_allows_additions_and_reports_removals_signatures_and_unpinned_targets()
    {
        using var directory = new Scratch();
        var approval = Path.Combine(directory.Path, "durable.approved.txt");
        var application = Builder().WithDurableEntity(Counter.Definition with { Decide = Decide })
            .WithDurableWorkflow(FinishingCardCharge.Definition);
        var text = DurableSurface.Generate(application);
        var original = Assert.Single(text.Split('\n'), line =>
            line.StartsWith($"operation\t\"{typeof(Service).FullName}.Read\"\t", StringComparison.Ordinal));

        var pinned = Assert.Single(text.Split('\n'), line => line.StartsWith(
            "continuation\t\"surface.on-read\"\texplicit", StringComparison.Ordinal));
        var beforeMove = pinned.Replace(nameof(OnRead), "PreviousContinuation", StringComparison.Ordinal);
        File.WriteAllLines(approval, [original, beforeMove]);
        DurableSurface.Verify(application, approval);
        Assert.Equal(text, File.ReadAllText(approval + ".received"));

        var strict = Assert.Throws<InvalidOperationException>(() =>
            DurableSurface.Verify(application, approval, requireExplicitNames: true));
        Assert.Contains($"Add [Durable(\"name\")] to {typeof(Service).FullName}.Read", strict.Message);
        Assert.Contains($"Use a direct service-call expression or named static continuation at {typeof(DurableSurfaceSpecs).FullName}.Decide", strict.Message);
        Assert.Contains($"Pass a stable name to Define for workflow {typeof(FinishingCardCharge).FullName}", strict.Message);

        var changedSignature = original.Replace("System.Int32@", "System.Int64@", StringComparison.Ordinal);
        var removed = original.Replace(".Read\"", ".Removed\"", StringComparison.Ordinal);
        File.WriteAllLines(approval, [changedSignature, removed]);
        var error = Assert.Throws<InvalidOperationException>(() => DurableSurface.Verify(application, approval));
        Assert.Contains("- " + changedSignature, error.Message);
        Assert.Contains("- " + removed, error.Message);
        Assert.Contains("+ " + original, error.Message);
        Assert.Contains("replace", error.Message);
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

        var error = Assert.Throws<InvalidOperationException>(() => DurableSurface.Verify(application, approved, previous));
        Assert.Contains(oldRow, error.Message);
        var proposed = File.ReadAllText(approved + ".received");
        Assert.Contains(oldRow, proposed);
        File.WriteAllText(approved, proposed);
        Assert.Throws<InvalidOperationException>(() => DurableSurface.Verify(application, approved, previous));

        File.WriteAllText(approved, current);
        var deleted = Assert.Throws<InvalidOperationException>(() => DurableSurface.Verify(application, approved, previous));
        Assert.Contains("dropped a previous entry", deleted.Message);
        Assert.Contains(oldRow, deleted.Message);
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
        var deleted = Assert.Throws<InvalidOperationException>(() => DurableSurface.Verify(application, approved, previous));
        Assert.Contains("dropped a previous retirement", deleted.Message);
        Assert.Contains(retirement, deleted.Message);
    }

    [Theory]
    [InlineData("retired: read.v1 System.Int32()")]
    [InlineData("retired: read.v1 System.Int32() #  ")]
    public void A_retirement_needs_a_reason(string retirement)
    {
        using var directory = new Scratch();
        var approved = Path.Combine(directory.Path, "durable.approved.txt");
        File.WriteAllLines(approved, [retirement]);
        var application = Builder().WithDurableEntity(Counter.Definition);

        var error = Assert.Throws<InvalidOperationException>(() => DurableSurface.Verify(application, approved));
        Assert.Contains("non-empty reason", error.Message);
    }

    [Fact]
    public void A_retired_name_cannot_return_with_a_different_signature()
    {
        using var directory = new Scratch();
        var approved = Path.Combine(directory.Path, "durable.approved.txt");
        var application = Builder().WithDurableEntity(Counter.Definition);
        File.WriteAllText(approved, DurableSurface.Generate(application) +
            "retired: surface.on-read System.Int32() # Replaced after pending work drained.\n");

        var error = Assert.Throws<InvalidOperationException>(() => DurableSurface.Verify(application, approved));
        Assert.Contains("Retired name 'surface.on-read' cannot be used with signature", error.Message);
    }

    private static AkkaConfigurationBuilder Builder() => new(new ServiceCollection(), "durable-surface");

    private static readonly Expression<Func<Service, Task<int>>> CachedCall = service => service.ReadCached();

    private static CounterDecision Decide(CounterState state, CounterCommand command, CounterContext ctx)
    {
        var direct = CounterWork.Call((Service service) => service.Read(Service.Argument()), then: OnRead);
        return state.Count > 0
            ? ctx.Then(direct, CounterWork.Call(CachedCall, then: OnRead))
            : ctx.Then(CounterWork.Call(ExpressionFromRuntime(), then: OnRead));
    }

    private static Expression<Func<Service, Task<int>>> ExpressionFromRuntime() =>
        throw new InvalidOperationException("Surface discovery must never run the decider.");

    [Durable("surface.on-read")]
    private static CounterDecision OnRead(CounterState state, int value, CounterContext ctx) =>
        throw new InvalidOperationException("Surface discovery must never run the continuation.");

    public sealed class Service
    {
        public Task<int> Read(int value) => throw new InvalidOperationException("Surface discovery must never call a service.");
        public Task<int> ReadCached() => throw new InvalidOperationException("Surface discovery must never call a service.");
        public static int Argument() => throw new InvalidOperationException("Surface discovery must never evaluate arguments.");
    }

    private sealed class Scratch : IDisposable
    {
        public string Path { get; } = Directory.CreateTempSubdirectory().FullName;

        public void Dispose() => Directory.Delete(Path, recursive: true);
    }
}
