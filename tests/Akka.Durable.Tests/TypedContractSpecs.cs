using System.Collections.Immutable;
using Akka.Durable.Tests.Fixtures;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Xunit;

namespace Akka.Durable.Tests;

/// <summary>Compile real callers to prove invalid calls cannot escape through overload resolution.</summary>
public sealed class TypedContractSpecs
{
    private static readonly ImmutableArray<MetadataReference> References =
        ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator)
        .Append(typeof(IEntityRef<>).Assembly.Location)
        .Append(typeof(Counter).Assembly.Location)
        .Distinct(StringComparer.Ordinal)
        .Select(path => MetadataReference.CreateFromFile(path))
        .ToImmutableArray<MetadataReference>();

    private static ImmutableArray<Diagnostic> Compile(string body)
    {
        var source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Akka.Actor;
            using Akka.Durable;
            using Akka.Durable.Tests.Fixtures;
            public static class Caller
            {
                public static void Call(IEntityRef<CounterCommand> entity,
                    DecisionContext<CounterState, CounterCommand, CounterEvent> ctx)
                {
            """ + body + """
                }
            }
            """;
        return Diagnostics(source).Where(d => d.Severity == DiagnosticSeverity.Error).ToImmutableArray();
    }

    private static ImmutableArray<Diagnostic> Diagnostics(string source) =>
        CSharpCompilation.Create("TypedContractProbe",
                [CSharpSyntaxTree.ParseText(source, new CSharpParseOptions(LanguageVersion.Preview))], References,
                new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary))
            .GetDiagnostics();

    [Fact]
    public void Command_contract_infers_Ask_and_bound_reply_types()
    {
        var errors = Compile("""
            Task<Accepted> accepted = entity.Ask(new Increment(1));
            Task<CountIs> count = entity.Ask(new GetCount());
            Decision<CounterCommand, CounterEvent> replied = ctx.Persist(new Incremented(1)).Reply(new Increment(1), new Accepted());
            Decision<CounterCommand, CounterEvent> executed = ctx.None()
                .Then(Counter.Compute(new IncrementViaService(1, false)))
                .Reply(new Increment(1), new Accepted());
            Decision<CounterCommand, CounterEvent> sent = ctx.Persist(new Incremented(1))
                .Then(Counter.Definition.At(new EntityId("b")).Ask(new Increment(1)))
                .Schedule("tick", TimeSpan.FromSeconds(1), new Increment(1));
            Decision<CounterCommand, CounterEvent> ran = ctx.None()
                .Then(Work.Issue(new WaitForGate()))
                .Reply(new GetCount(), new CountIs(0))
                .Stop();
            Decision<CounterCommand, CounterEvent> ignored = ctx.Ignore();
            Decision<CounterCommand, CounterEvent> stashed = ctx.Stash();
            Decision<CounterCommand, CounterEvent> unhandled = ctx.Unhandled();
            """);

        Assert.True(errors.IsEmpty, string.Join(Environment.NewLine, errors));
    }

    public static TheoryData<string> InvalidCalls =>
    [
        "entity.Ask(new Noop());",
        "entity.Ask<CountIs>(new Increment(1));",
        "entity.Ask(new Adjust(1));",
        "ICanTell untyped = entity;",
        "ctx.None().Reply(new Increment(1), new CountIs(0));",
        "ctx.None().Reply(new Adjust(1), new CountIs(0));",
        "ctx.None().Reply(new Accepted());",
        "ctx.None().Reply(new Noop(), new Accepted());",
        "ctx.None().Reply(new Adjust(1), new Accepted());",
        "ctx.None().Schedule(\"tick\", TimeSpan.FromSeconds(1), new Adjust(1));",
        "ctx.None().Then(Counter.Definition.At(new EntityId(\"b\")).Ask(new Adjust(1)));",
        "ctx.Persist(new Added(1));",
    ];

    [Theory]
    [MemberData(nameof(InvalidCalls))]
    public void Invalid_calls_fail_compilation(string body) => Assert.NotEmpty(Compile(body));

    [Theory]
    [InlineData("ctx.None().Execute(new object());", "CS1061")]
    [InlineData("ctx.None().Run<Gate>((gate, ct) => gate.WaitAsync(ct));", "CS1061")]
    [InlineData("ctx.None().Send(new EntityId(\"other\"), new Increment(1));", "CS1061")]
    [InlineData("ctx.None().Tell(new EntityId(\"other\"), new Increment(1));", "CS1501")]
    [InlineData("Counter.Definition.Uses(null);", "CS1061")]
    [InlineData("Counter.Definition.Effect((EffectContext context, Gate gate, Noop _) => Task.CompletedTask);", "CS1061")]
    [InlineData("Counter.Definition.WorkflowEffect<Noop, int>(null, null);", "CS1061")]
    [InlineData("var old = Counter.Definition with { GaveUp = notice => new Noop() };", "CS0117")]
    public void Removed_entity_effect_members_are_not_callable(string body, string diagnosticId) =>
        Assert.Contains(Compile(body), diagnostic => diagnostic.Id == diagnosticId);

    [Theory]
    [InlineData("ignore")]
    [InlineData("stash")]
    [InlineData("unhandled")]
    public void Non_handled_decisions_reject_fluent_changes(string choice)
    {
        var ctx = new DecisionContext<CounterState, CounterCommand, CounterEvent>(
            new EntityId("entity"), Counter.TypeName, DateTimeOffset.UnixEpoch);
        var decision = choice switch
        {
            "ignore" => ctx.Ignore(),
            "stash" => ctx.Stash(),
            "unhandled" => ctx.Unhandled(),
            _ => throw new ArgumentOutOfRangeException(nameof(choice)),
        };

        var error = Assert.Throws<InvalidOperationException>(() => decision.Persist(new Incremented(1)));
        Assert.Contains("Only a handled decision", error.Message);
    }

    public static TheoryData<string, bool> StatusReaders => new()
    {
        { "OrderPlaced => 0, OrderFailed => 1, OrderCancelled => 2,", false },
        { "OrderPlaced => 0, OrderFailed => 1,", true },
    };

    /// <summary>
    /// A status reader with no catch-all arm: the compiler checks it against every case of the outcome union, and
    /// reports CS8509 (an error under TreatWarningsAsErrors) when a case has no arm.
    /// </summary>
    [Theory]
    [MemberData(nameof(StatusReaders))]
    public void A_status_reader_without_a_catch_all_arm_is_checked_against_every_outcome(string arms, bool reported)
    {
        var diagnostics = Diagnostics($$"""
            using Akka.Durable;
            using Akka.Durable.Tests.Fixtures.Checkouts;
            public static class Reader
            {
                public static int Read(StepWorkflowStatus<PlaceOrder, CheckoutOutcome> status) => status.Outcome switch { {{arms}} };
            }
            """);

        Assert.Empty(diagnostics.Where(d => d.Severity == DiagnosticSeverity.Error));
        Assert.Equal(reported, diagnostics.Any(d => d.Id == "CS8509"));
    }
}
