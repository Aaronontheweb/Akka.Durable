using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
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
        using IntentWork = Akka.Durable.Work<IntentState, IntentCommand, IntentEvent>;
        using IntentDecision = Akka.Durable.Decision<IntentCommand, IntentEvent>;
        using IntentContext = Akka.Durable.DecisionContext<IntentState, IntentCommand, IntentEvent>;

        public sealed record IntentState;
        public sealed record IntentCommand;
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

        public interface IStripeCharges
        {
            Task<ConfirmAnswer> Confirm(string payment, CardPayment card, int attempt, CancellationToken token);
        }

        public static class PaymentIntent
        {
            private static readonly BoundedRetry ChargePolicy = Retry.Once;
            private static readonly TimeSpan ChargeKeyTrustedFor = TimeSpan.FromDays(1);

            public static IntentWork Confirm(CardPayment p, Asked asked) =>
                IntentWork.Call((IStripeCharges s) => s.Confirm(asked.Payment!, p, asked.Attempt, Durable.Token),
                    ChargePolicy, with: asked,
                    @while: StillCharging,
                    notAfter: asked.ChosenAt + ChargeKeyTrustedFor,
                    then: OnConfirmed, gaveUp: OnConfirmGaveUp);

            public static IntentDecision OnConfirmed(IntentState state, ConfirmAnswer answer, Asked asked, IntentContext ctx) =>
                answer switch
                {
                    Confirmed => new IntentDecision(),
                    Declined => new IntentDecision(),
                };

            public static IntentDecision OnConfirmGaveUp(IntentState state, Asked asked, IntentContext ctx) => new();

            private static bool StillCharging(IntentState state, Asked asked) => asked.Attempt > 0;

            public static void SendSignal(WorkflowDefinition<CardPayment, IntentState, PaymentSignal, IntentEvent> workflow) =>
                workflow.Of(new WorkflowId("payment-1")).Signal(new VoidRequested());

            public static WorkItem StartWorkflow(WorkflowDefinition<CardPayment, IntentState, PaymentSignal, IntentEvent> workflow) =>
                workflow.Start(new WorkflowId("payment-1"), new CardPayment());
        }
        """;

    [Fact]
    public void Call_infers_service_result_and_context_from_typed_lambda_and_named_methods()
    {
        var (compilation, caller) = Compile(Caller);
        Assert.Empty(Problems(compilation));

        var cancellationToken = TestContext.Current.CancellationToken;
        var call = caller.GetRoot(cancellationToken).DescendantNodes().OfType<InvocationExpressionSyntax>()
            .Single(node => node.Expression.ToString() == "IntentWork.Call");
        var factory = Assert.IsAssignableFrom<IMethodSymbol>(
            compilation.GetSemanticModel(caller).GetSymbolInfo(call, cancellationToken).Symbol);
        Assert.Equal(new[] { "IStripeCharges", "ConfirmAnswer", "Asked" }, factory.TypeArguments.Select(type => type.Name));
    }

    [Theory]
    [InlineData("Asked asked, IntentContext ctx) =>\n        answer switch", "string asked, IntentContext ctx) =>\n        answer switch", "CS1503|CS0123")]
    [InlineData("union ConfirmAnswer(Confirmed, Declined)", "union ConfirmAnswer(Confirmed, Declined, Pending)", "CS8509")]
    [InlineData("then: OnConfirmed, gaveUp: OnConfirmGaveUp", "then: OnConfirmed", "CS1503|CS7036|CS1929")]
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
            var diagnostic = Assert.Single(Problems(compilation));
            Assert.Contains(diagnostic.Id, expected.Split('|'));
        }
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
