using Akka.Durable.Steps;
using Akka.Durable.TestKit;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using Step = Akka.Durable.Steps.Step<int, string>;

namespace Akka.Durable.Tests.Steps;

public sealed class StepDefinitionSpecs
{
    [Fact]
    public async Task Host_start_names_the_missing_signal_case_and_step_even_when_no_step_uses_the_case()
    {
        using var fixture = new StepSqlHost();
        using var host = fixture.Build((builder, _) => builder.WithStepFlow(Unplaced.Definition));
        var error = await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync(fixture.Ct));
        Assert.Contains("step 'Waiting' leaves PayNow unplaced", error.ToString());
        Assert.Contains("Add .On<PayNow>", error.ToString());
    }

    [Fact]
    public async Task Host_start_reports_duplicate_names()
    {
        using var fixture = new StepSqlHost();
        using var host = fixture.Build((builder, _) => builder.WithStepFlow(DuplicateName.Definition));
        var error = await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync(fixture.Ct));
        Assert.Contains("Step name 'duplicate' is used twice", error.ToString());
        Assert.Contains("[Durable(\"name\")]", error.ToString());
    }

    [Fact]
    public async Task Host_start_names_the_missing_service_registration()
    {
        using var fixture = new StepSqlHost();
        using var host = fixture.Build((builder, _) => builder.WithStepFlow(ReadInt.Definition));
        var error = await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync(fixture.Ct));
        Assert.Contains("services.AddScoped<IStepService, YourImplementation>()", error.ToString());
    }

    [Fact]
    public async Task Host_start_checks_the_call_answer_serializer()
    {
        using var fixture = new StepSqlHost();
        using var host = fixture.Build((builder, _) => builder.WithStepFlow(ReadObject.Definition),
            services => services.AddSingleton<IStepService, StepService>());
        var error = await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync(fixture.Ct));
        Assert.Contains("Answer of step 'Read'", error.ToString());
        Assert.Contains("no serializer is registered", error.ToString());
        Assert.Contains("WithCustomSerializer", error.ToString());
    }

    [Fact]
    public async Task Host_start_requires_gave_up_for_bounded_policy()
    {
        using var fixture = new StepSqlHost();
        using var host = fixture.Build((builder, _) => builder.WithStepFlow(BoundedWithoutGiveUp.Definition));
        var error = await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync(fixture.Ct));
        Assert.Contains("Add gaveUp: to Step.Call", error.ToString());
    }

    [Fact]
    public async Task A_compiled_definition_builds_each_declaration_once()
    {
        using var fixture = new StepSqlHost();
        using var host = await fixture.Start((builder, _) => builder.WithStepFlow(CountDeclaration.Definition));
        Assert.Equal(1, CountDeclaration.Calls);
        Flow.Test(CountDeclaration.Definition).At(CountDeclaration.Waiting, 7).Answer().ShouldFinish("7");
        var run = CountDeclaration.Definition.At(StepSqlHost.System(host), new WorkflowId("once"));
        Assert.Equal("Waiting", (await run.StartAsync(7, fixture.Ct)).Step);
        await run.SignalAsync("signal", 6, fixture.Ct);
        Assert.Equal(1, CountDeclaration.Calls);
        await host.StopAsync(fixture.Ct);
    }

    [Fact]
    public void The_surface_lists_the_operation_and_answer_and_applies_the_existing_retirement_rules()
    {
        using var scratch = new Scratch();
        var previous = Path.Combine(scratch.Path, "previous.txt");
        var approved = Path.Combine(scratch.Path, "approved.txt");
        var before = DurableSurface.Generate(Builder().WithStepFlow(ReadInt.Definition));
        var row = Assert.Single(before.Split('\n'), l => l.StartsWith("step\t\"step-surface/Read\"", StringComparison.Ordinal));
        Assert.Contains(".ReadInt", row);
        Assert.Contains("answer System.Int32@", row);
        File.WriteAllText(previous, before);
        File.WriteAllText(approved, before);

        var changed = Builder().WithStepFlow(ReadText.Definition);
        Assert.Contains("answer System.String@", DurableSurface.Generate(changed));
        var mismatch = Assert.Throws<InvalidOperationException>(() => DurableSurface.Verify(changed, approved, previous));
        Assert.Contains(row, mismatch.Message);

        var removed = Builder().WithStepFlow(ReplaceStep.Definition);
        Assert.Contains(row, Assert.Throws<InvalidOperationException>(() => DurableSurface.Verify(removed, approved, previous)).Message);
        var columns = row.Split('\t');
        var retirement = $"retired: {columns[1]} {columns[4]} # Drained the old step.";
        File.WriteAllText(approved, before.Replace(row, retirement, StringComparison.Ordinal));
        DurableSurface.Verify(removed, approved, previous);
        Assert.Contains("Retired name", Assert.Throws<InvalidOperationException>(() =>
            DurableSurface.Verify(changed, approved, previous)).Message);
    }

    private static AkkaConfigurationBuilder Builder() => new(new ServiceCollection(), "step-surface");

    private static class Unplaced
    {
        internal static readonly StepFlow<int, string> Definition =
            Flow.Define("unplaced", (int n) => Go.To(Waiting, n)).Signals<CardSignal>()
                .InEveryStep(on => on.Ignore<ChargeSucceeded>().Ignore<ChargeDeclined>().Ignore<CancelCharge>());

        private static Step Waiting() => Step.WaitUntil((_, ctx) => ctx.Now).Then(_ => Go.Finish("done"));
    }

    private static class DuplicateName
    {
        internal static readonly StepFlow<int, string> Definition = Flow.Define("duplicate", (int n) => Go.To(First, n));

        [Durable("duplicate")]
        private static Step First() => Step.WaitUntil((_, ctx) => ctx.Now).Then(n => Go.To(Second, n));

        [Durable("duplicate")]
        private static Step Second() => Step.WaitUntil((_, ctx) => ctx.Now).Then(_ => Go.Finish("done"));
    }

    private static class ReadInt
    {
        internal static readonly StepFlow<int, string> Definition = Flow.Define("step-surface", (int n) => Go.To(Read, n));

        private static Step Read() => Step.Call((IStepService s, int n) => s.ReadInt(n)).Then((_, n) => Go.Finish(n.ToString()));
    }

    private static class ReadText
    {
        internal static readonly StepFlow<int, string> Definition = Flow.Define("step-surface", (int n) => Go.To(Read, n));

        private static Step Read() => Step.Call((IStepService s, int n) => s.ReadText(n)).Then((_, text) => Go.Finish(text));
    }

    private static class ReadObject
    {
        internal static readonly StepFlow<int, string> Definition = Flow.Define("bad-answer", (int n) => Go.To(Read, n));

        private static Step Read() => Step.Call((IStepService s, int n) => s.ReadObject(n)).Then((_, result) => Go.Finish(result.Value));
    }

    private static class BoundedWithoutGiveUp
    {
        internal static readonly StepFlow<int, string> Definition = Flow.Define("bounded", (int n) => Go.To(Read, n));

        private static Step Read() => Step.Call((IStepService s, int n) => s.ReadInt(n), Retry.Once)
            .Then((_, n) => Go.Finish(n.ToString()));
    }

    private static class ReplaceStep
    {
        internal static readonly StepFlow<int, string> Definition = Flow.Define("step-surface", (int n) => Go.To(Replacement, n));

        private static Step Replacement() => Step.Call((IStepService s, int n) => s.ReadInt(n))
            .Then((_, n) => Go.Finish(n.ToString()));
    }

    private static class CountDeclaration
    {
        private static int _calls;
        internal static int Calls => Volatile.Read(ref _calls);
        internal static readonly StepFlow<int, string> Definition = Flow.Define("count-declarations", (int n) => Go.To(Waiting, n));

        internal static Step Waiting()
        {
            Interlocked.Increment(ref _calls);
            return Step.WaitUntil((_, ctx) => ctx.Now.AddHours(1)).Then(n => Go.Finish(n.ToString())).Ignore<int>();
        }
    }

    public sealed record UnboundAnswer(string Value);

    public interface IStepService
    {
        Task<int> ReadInt(int number);
        Task<string> ReadText(int number);
        Task<UnboundAnswer> ReadObject(int number);
    }

    private sealed class StepService : IStepService
    {
        public Task<int> ReadInt(int number) => Task.FromResult(number);
        public Task<string> ReadText(int number) => Task.FromResult(number.ToString());
        public Task<UnboundAnswer> ReadObject(int number) => Task.FromResult(new UnboundAnswer(number.ToString()));
    }

    private sealed class Scratch : IDisposable
    {
        public string Path { get; } = Directory.CreateTempSubdirectory("step-surface-").FullName;
        public void Dispose() => Directory.Delete(Path, recursive: true);
    }
}
