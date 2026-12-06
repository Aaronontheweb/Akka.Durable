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

            public static void SendSignal(WorkflowType<CardPayment, PaymentSignal, IntentEvent> workflow) =>
                workflow.Of(new WorkflowId("payment-1")).Signal(new VoidRequested());

            public static WorkItem StartWorkflow(WorkflowType<CardPayment, PaymentSignal, IntentEvent> workflow) =>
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
    [InlineData("ctx.Schedule(\"retry\", TimeSpan.Zero, new CardPayment())", "CS1503")]
    [InlineData("ctx.Reply(new AskIntent(), new Declined())", "CS1503|CS0411")]
    [InlineData("ctx.Schedule(\"retry\", TimeSpan.Zero, new IntentCommand())", null)]
    [InlineData("ctx.Reply(new AskIntent(), new Confirmed())", null)]
    [InlineData("ctx.Then(Confirm(new CardPayment(), new Asked(\"payment\", 1, ctx.UtcNow)))", null)]
    public void Short_decisions_preserve_the_command_and_reply_types(string expression, string? error)
    {
        var source = Caller.Replace("public static class PaymentIntent", """
            public sealed class AskIntent : IReplies<IntentCommand, Confirmed>
            {
                public IntentCommand ToCommand() => new();
            }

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
    [InlineData("WorkGiveUpReason", true)]
    [InlineData("string", false)]
    public void Give_up_can_take_a_typed_reason(string reasonType, bool valid)
    {
        var source = Caller.Replace("OnConfirmGaveUp(IntentState state, Asked asked",
            $"OnConfirmGaveUp(IntentState state, {reasonType} reason, Asked asked", StringComparison.Ordinal);
        var (compilation, _) = Compile(source);
        if (valid)
            Assert.Empty(Problems(compilation));
        else
            Assert.Contains(Problems(compilation), diagnostic => diagnostic.Id is "CS0123" or "CS1503");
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

    private const string CallRace = """
        using System;
        using System.Threading.Tasks;
        using Akka.Durable;

        public sealed record CancelRequested;
        public sealed record PaidByHand;
        public readonly union InvoiceSignal(CancelRequested);
        public interface ICharges { Task<int> StartCharge(string invoice); }

        public sealed class ChargeCard(ICharges charges) : Workflow<string, InvoiceSignal, int>
        {
            protected override async Durable<int> Run(string invoice, WorkflowContext<InvoiceSignal> ctx)
            {
                var h = ctx.Start(() => charges.StartCharge(invoice), Retry.Once, gaveUp: failure => -1);
                return (await ctx.Wait(h, until: DateTimeOffset.UnixEpoch)) switch
                {
                    WorkflowCallAnswered<int> answer => answer.Answer,
                    WorkflowSignal<InvoiceSignal> signal => signal.Signal switch
                    {
                        CancelRequested => 0,
                    },
                    WorkflowDeadline => -2,
                };
            }
        }
        """;

    [Fact]
    public void Adding_a_signal_breaks_the_exhaustive_switch_over_a_call_race_signal()
    {
        Assert.Empty(Problems(Compile(CallRace).Compilation));
        var extended = CallRace.Replace("InvoiceSignal(CancelRequested)", "InvoiceSignal(CancelRequested, PaidByHand)", StringComparison.Ordinal);
        var diagnostic = Assert.Single(Problems(Compile(extended).Compilation));
        Assert.Equal("CS8509", diagnostic.Id);
        Assert.Contains("PaidByHand", diagnostic.GetMessage());
    }

    [Fact]
    public void A_bounded_call_handle_requires_a_give_up_mapper()
    {
        var missing = CallRace.Replace(", gaveUp: failure => -1", "", StringComparison.Ordinal);
        Assert.Contains(Problems(Compile(missing).Compilation), diagnostic => diagnostic.Id is "CS1503" or "CS7036");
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

    private const string Workflows = """
        using System;
        using System.Threading.Tasks;
        using Akka.Durable;

        public sealed record VoidRequested;
        public sealed record InvoicePaid;
        public sealed record RetryRequested;
        public sealed record ChildCancel;
        public sealed record CardCharged;
        public sealed record CardDeclined;
        public sealed record CardExpired;
        public readonly union InvoiceSignal(VoidRequested, InvoicePaid);
        public readonly union CardSignal(ChildCancel);
        public readonly union CardOutcome(CardCharged, CardDeclined);

        public sealed class Pay : Workflow<string, CardSignal, CardOutcome>
        {
            public static readonly WorkflowType<string, CardSignal, CardOutcome> Definition = Define<Pay>();

            protected override async Durable<CardOutcome> Run(string input, WorkflowContext<CardSignal> ctx) =>
                (await ctx.Wait()) switch { ChildCancel => new CardDeclined() };
        }

        public sealed class Invoice : Workflow<string, InvoiceSignal, bool>
        {
            public static readonly WorkflowType<string, InvoiceSignal, bool> Definition = Define<Invoice>();

            protected override async Durable<bool> Run(string input, WorkflowContext<InvoiceSignal> ctx)
            {
                var payment = ctx.Start(Pay.Definition, input);
                var first = await ctx.Wait(until: ctx.Now);
                if (first.Value is WorkflowSignal<InvoiceSignal> received)
                {
                    return received.Signal switch { VoidRequested => false, InvoicePaid => true };
                }
                return (await payment) switch { CardCharged => true, CardDeclined => false };
            }
        }

        public static class Sender
        {
            public static WorkItem TellInvoice() => Invoice.Definition.Of(new WorkflowId("invoice")).Signal(new InvoicePaid());
            public static Task<WorkflowSignalStatus> SignalInvoice(WorkflowRunRef<string, InvoiceSignal, bool> run) =>
                run.Signal(new InvoicePaid());
        }
        """;

    [Fact]
    public void A_workflow_and_its_callers_compile_with_exhaustive_switches_and_typed_signals()
    {
        var (compilation, _) = Compile(Workflows);
        Assert.Empty(Problems(compilation));
    }

    [Theory]
    [InlineData("union InvoiceSignal(VoidRequested, InvoicePaid)", "union InvoiceSignal(VoidRequested, InvoicePaid, RetryRequested)", "CS8509")]
    [InlineData("union CardOutcome(CardCharged, CardDeclined)", "union CardOutcome(CardCharged, CardDeclined, CardExpired)", "CS8509")]
    [InlineData(".Signal(new InvoicePaid())", ".Signal(new ChildCancel())", "CS1503")]
    [InlineData("run.Signal(new InvoicePaid())", "run.Signal(new ChildCancel())", "CS1503")]
    [InlineData("Workflow<string, InvoiceSignal, bool>", "Workflow<string, string, bool>", "CS0311")]
    [InlineData("(await ctx.Wait()) switch { ChildCancel", "(await ctx.Wait()) switch { VoidRequested", "CS8121")]
    public void Workflow_waits_and_sends_enforce_their_protocols(string before, string after, string error)
    {
        var position = Workflows.IndexOf(before, StringComparison.Ordinal);
        Assert.True(position >= 0);
        var source = string.Concat(Workflows.AsSpan(0, position), after, Workflows.AsSpan(position + before.Length));
        var (compilation, _) = Compile(source);
        Assert.Contains(Problems(compilation), problem => problem.Id == error);
    }
}
