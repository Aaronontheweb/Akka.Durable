using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Xunit;

namespace Akka.Durable.CompileTests;

public sealed class WorkContractSpecs
{
    private static readonly ImmutableArray<MetadataReference> References =
        ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator)
        .Append(typeof(WorkItem).Assembly.Location)
        .Distinct(StringComparer.Ordinal)
        .Select(path => MetadataReference.CreateFromFile(path))
        .ToImmutableArray<MetadataReference>();

    private const string Caller = """
        using System;
        using System.Threading;
        using System.Threading.Tasks;
        using Akka.Durable;
        using IntentDecision = Akka.Durable.Decision<IntentCommand, IntentEvent>;
        using IntentContext = Akka.Durable.DecisionContext<IntentState, IntentCommand, IntentEvent>;

        public sealed record IntentState;
        public record IntentCommand;
        public sealed record ChargeAnswered(Asked Request, bool Success);
        public sealed record ChargeFailed(Asked Request, WorkGiveUpReason Reason);
        public readonly union IntentOutcome(ChargeAnswered, ChargeFailed);
        public sealed record IntentEvent;
        public sealed record CardPayment;
        public sealed record Asked(string Payment, int Attempt, DateTimeOffset ChosenAt);
        public sealed record Confirmed;
        public sealed record Declined;
        public sealed record Pending;
        public readonly union ConfirmAnswer(Confirmed, Declined);
        public sealed record VoidRequested;
        public sealed record ReminderRequested;
        public readonly union PaymentSignal(VoidRequested);
        public readonly union CampaignSignal(ReminderRequested);

        public interface ICharges
        {
            Task<ConfirmAnswer> Confirm(string payment, CardPayment card, int attempt, CancellationToken token);
        }

        public static class PaymentIntent
        {
            private static readonly BoundedRetry ChargePolicy = Retry.Once;
            private static readonly TimeSpan ChargeKeyTrustedFor = TimeSpan.FromDays(1);

            public static WorkItem Confirm(CardPayment p, Asked asked) =>
                Work.Issue(new ConfirmCharge(p, asked));

            public sealed record ConfirmCharge(CardPayment Card, Asked Request);

            public static readonly EntityDefinition<IntentState, IntentCommand, IntentEvent, IntentOutcome> Definition =
                new EntityDefinition<IntentState, IntentCommand, IntentEvent, IntentOutcome>(
                    new EntityTypeName("payment"), _ => new IntentState(), (_, _, ctx) => ctx.Ignore(),
                    (_, outcome, ctx) => outcome switch
                    {
                        ChargeAnswered => ctx.Ignore(),
                        ChargeFailed => ctx.Ignore(),
                    }, (state, _) => state,
                    effects: effects => effects.Effect((EffectContext context, ICharges service, ConfirmCharge effect) =>
                        service.Confirm(effect.Request.Payment, effect.Card, effect.Request.Attempt, context.Token),
                    answer: OnConfirmed, gaveUp: OnConfirmGaveUp,
                    retry: ChargePolicy,
                    guard: (_, e) => e.Request.Attempt > 0,
                    notAfter: e => e.Request.ChosenAt + ChargeKeyTrustedFor));

            public static IntentOutcome OnConfirmed(ConfirmCharge effect, ConfirmAnswer answer) =>
                answer switch
                {
                    Confirmed => new ChargeAnswered(effect.Request, true),
                    Declined => new ChargeAnswered(effect.Request, false),
                };

            public static IntentOutcome OnConfirmGaveUp(ConfirmCharge effect, WorkGaveUp failure) =>
                new ChargeFailed(effect.Request, failure.Reason);

            public static void SendSignal(StepWorkflow<CardPayment, PaymentSignal, NoMessage, IntentEvent> workflow) =>
                workflow.Of(new WorkflowId("payment-1")).Signal(new VoidRequested());

            public static WorkItem StartWorkflow(StepWorkflow<CardPayment, PaymentSignal, NoMessage, IntentEvent> workflow) =>
                workflow.Start(new WorkflowId("payment-1"), new CardPayment());
        }
        """;

    [Theory]
    [InlineData("answer: OnConfirmed", "answer: (_, _) => new IntentCommand()")]
    [InlineData("gaveUp: OnConfirmGaveUp", "gaveUp: (_, _) => new IntentCommand()")]
    public void Effect_mappers_cannot_return_a_command(string before, string after)
    {
        Assert.Empty(Problems(Compile(Caller).Compilation));
        var invalid = Caller.Replace(before, after, StringComparison.Ordinal);
        Assert.Contains(Problems(Compile(invalid).Compilation), diagnostic =>
            diagnostic.Id == "CS0029" && diagnostic.GetMessage().Contains("IntentOutcome", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("result with bounded retries", true, "retry: Retry.Once")]
    [InlineData("result with a guard", true, "guard: (_, _) => true")]
    [InlineData("result with a deadline", true, "notAfter: _ => DateTimeOffset.UnixEpoch")]
    [InlineData("completion with bounded retries", false, "retry: Retry.Once")]
    [InlineData("completion with a guard", false, "guard: (_, _) => true")]
    [InlineData("completion with a deadline", false, "notAfter: _ => DateTimeOffset.UnixEpoch")]
    public void Effects_that_can_give_up_require_a_mapper(string caseName, bool withResult, string stop)
    {
        var handler = withResult ? "Task.FromResult(1), answer: (_, result) => result" : "Task.CompletedTask";
        string Source(string mapper) => $$"""
            using System;
            using System.Threading.Tasks;
            using Akka.Durable;
            sealed record Send;
            static class Setup
            {
                static object Register() => new EntityDefinition<int, int, int, int>(
                    new("result"), _ => 0, (_, _, ctx) => ctx.Ignore(), (_, _, ctx) => ctx.Ignore(), (state, _) => state,
                    effects: effects => effects.Effect((EffectContext ctx, Send effect) => {{handler}}, {{stop}}{{mapper}}));
            }
            """;
        var valid = Source(", gaveUp: (_, failure) => failure.Delivery.Attempt");
        Assert.Empty(Problems(Compile(valid).Compilation));
        var errors = Problems(Compile(Source("")).Compilation).ToArray();
        Assert.True(errors.Length > 0, $"{caseName} compiles without a give-up mapper.");
    }

    [Theory]
    [InlineData("retry: Retry.Once")]
    [InlineData("guard: (_, _) => true")]
    [InlineData("notAfter: _ => DateTimeOffset.UnixEpoch")]
    public void Ack_only_entities_accept_only_unbounded_effects(string stop)
    {
        var source = $$"""
            using System;
            using System.Threading.Tasks;
            using Akka.Durable;
            sealed record Send;
            static class Setup
            {
                static object Register() => new EntityDefinition<int, int, int>(
                    new("ack"), _ => 0, (_, _, ctx) => ctx.Ignore(), (state, _) => state,
                    effects: effects => effects.Effect((EffectContext ctx, Send effect) => Task.CompletedTask, {{stop}}));
            }
            """;
        Assert.Empty(Problems(Compile(source.Replace(stop,
            "retry: Retry.UntilAcknowledged(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1))", StringComparison.Ordinal)).Compilation));
        Assert.Contains(Problems(Compile(source).Compilation), error => error.Id is "CS1503" or "CS1739" or "CS0411");
    }

    [Theory]
    [InlineData("ctx.Schedule(\"retry\", TimeSpan.Zero, new CardPayment())", "CS1503")]
    [InlineData("ctx.Reply(new AskIntent(), new Declined())", "CS1503|CS0411")]
    [InlineData("ctx.Schedule(\"retry\", TimeSpan.Zero, new IntentCommand())", null)]
    [InlineData("ctx.Reply(new AskIntent(), new Confirmed())", null)]
    [InlineData("ctx.Then(Confirm(new CardPayment(), new Asked(\"payment\", 1, ctx.UtcNow)))", null)]
    public void Short_decisions_preserve_the_command_and_reply_types(string expression, string? error)
    {
        var source = Caller.Replace("public static class PaymentIntent", """
            public sealed record AskIntent : IntentCommand, IReplies<IntentCommand, Confirmed>;

            public static class PaymentIntent
            """, StringComparison.Ordinal).Replace("private static readonly BoundedRetry", $$"""
            public static IntentDecision Decide(IntentContext ctx) => {{expression}};

            private static readonly BoundedRetry
            """, StringComparison.Ordinal);
        var (compilation, _) = Compile(source);
        if (error is null)
            Assert.Empty(Problems(compilation));
        else
            Assert.Contains(Assert.Single(Problems(compilation)).Id, error.Split('|'));
    }

    [Theory]
    [InlineData("WorkGaveUp", true)]
    [InlineData("string", false)]
    public void Give_up_can_take_a_typed_reason(string reasonType, bool valid)
    {
        var source = Caller.Replace("OnConfirmGaveUp(ConfirmCharge effect, WorkGaveUp failure",
            $"OnConfirmGaveUp(ConfirmCharge effect, {reasonType} failure", StringComparison.Ordinal);
        var (compilation, _) = Compile(source);
        if (valid)
            Assert.Empty(Problems(compilation));
        else
            // A handler has two shapes, with and without a service. With no applicable overload, C# can report the
            // error inside another lambda of the call (CS1061) in place of the give-up argument. It still fails to build.
            Assert.Contains(Problems(compilation), diagnostic => diagnostic.Id is "CS0123" or "CS1503" or "CS0411" or "CS1061");
    }

    [Theory]
    [InlineData("ConfirmAnswer answer", "object answer", "CS0123|CS8509")]
    [InlineData("union ConfirmAnswer(Confirmed, Declined)", "union ConfirmAnswer(Confirmed, Declined, Pending)", "CS8509")]
    [InlineData("Signal(new VoidRequested())", "Signal(new ReminderRequested())", "CS1503")]
    public void Incorrect_work_fails_at_the_call_site_or_continuation(string before, string after, string expected)
    {
        foreach (var lineEnding in new[] { "\n", "\r\n" })
        {
            var caller = Caller.ReplaceLineEndings(lineEnding);
            var source = caller.ReplaceLineEndings("\n");
            var modified = source.Replace(before, after, StringComparison.Ordinal);
            Assert.False(string.Equals(source, modified, StringComparison.Ordinal),
                $"The replacement did not change Caller.cs. Check the text to replace:{Environment.NewLine}{before}");

            var (compilation, _) = Compile(modified);
            var diagnostics = Problems(compilation).Select(problem => problem.Id).Distinct().Order().ToArray();
            Assert.Equal(expected.Split('|').Order().ToArray(), diagnostics);
        }
    }

    [Fact]
    public void A_step_work_answer_cannot_be_sent_as_a_signal()
    {
        const string valid = """
            using Akka.Durable;
            public sealed record Initial;
            public sealed record ExternalSignal;
            public sealed record WorkAnswer;
            public sealed record Outcome;
            public readonly union Signals(ExternalSignal);
            public readonly union Answers(WorkAnswer);
            public static class Caller
            {
                private static readonly StepWorkflow<Initial, Signals, Answers, Outcome> Workflow =
                    new(new WorkflowName("compile-step"), steps: steps => steps.Step<Initial>(
                        on: on => on.Signal<ExternalSignal>((_, _, ctx) => ctx.Finish(new Outcome()))));

                public static WorkItem Signal() => Workflow.Of(new WorkflowId("run")).Signal(new ExternalSignal());
            }
            """;
        Assert.Empty(Problems(Compile(valid).Compilation));
        var invalid = valid.Replace("Signal(new ExternalSignal())", "Signal(new WorkAnswer())", StringComparison.Ordinal);
        var problem = Assert.Single(Problems(Compile(invalid).Compilation));
        Assert.Equal("CS1503", problem.Id);
        Assert.Contains("Signals", problem.GetMessage());
    }

    [Theory]
    [InlineData("", true)]
    [InlineData(", delivered: new Delivered(), notDelivered: new NotDelivered()", true)]
    [InlineData(", delivered: new Delivered()", false)]
    [InlineData(", notDelivered: new NotDelivered()", false)]
    public void Signal_outcome_arguments_are_required_together(string arguments, bool valid)
    {
        var source = $$"""
            using Akka.Durable;
            public sealed record Notice;
            public sealed record Delivered;
            public sealed record NotDelivered;
            public static class Caller
            {
                public static WorkItem Signal(WorkflowTarget<Notice> target) => target.Signal(new Notice(){{arguments}});
            }
            """;
        var problems = Problems(Compile(source).Compilation);
        if (valid)
            Assert.Empty(problems);
        else
            Assert.Contains(Assert.Single(problems).Id, new[] { "CS7036", "CS1739" });
    }

    private static (CSharpCompilation Compilation, SyntaxTree Caller) Compile(string source)
    {
        var options = new CSharpParseOptions(LanguageVersion.Preview);
        var caller = CSharpSyntaxTree.ParseText(source, options, "Caller.cs");
        var compilation = CSharpCompilation.Create("WorkContractProbe",
            [caller],
            References, new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary,
                generalDiagnosticOption: ReportDiagnostic.Error, nullableContextOptions: NullableContextOptions.Enable));
        return (compilation, caller);
    }

    private static IEnumerable<Diagnostic> Problems(CSharpCompilation compilation) =>
        compilation.GetDiagnostics().Where(diagnostic => diagnostic.Severity == DiagnosticSeverity.Error);
}
