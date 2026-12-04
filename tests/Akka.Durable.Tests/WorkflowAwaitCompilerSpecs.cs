using System.Collections.Immutable;
using Akka.Durable.Analyzers;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;
using Xunit;

namespace Akka.Durable.Tests;

public sealed class WorkflowAwaitCompilerSpecs
{
    private static readonly ImmutableArray<MetadataReference> References =
        ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator)
        .Append(typeof(WorkflowAwait<>).Assembly.Location)
        .Distinct(StringComparer.Ordinal)
        .Select(path => MetadataReference.CreateFromFile(path))
        .ToImmutableArray<MetadataReference>();

    [Theory]
    [InlineData("await Task.CompletedTask; return 0;", "ADW001")]
    [InlineData("async Task<int> Read() => await Task.FromResult(0); return await Read();", "ADW001")]
    [InlineData("return (await flow.Receive()) switch { Paid => 1, _ => 0 };", "ADW002")]
    [InlineData("switch (await flow.Receive()) { case Paid: return 1; default: return 0; }", "ADW002")]
    public async Task Invalid_phases_report_the_corresponding_compiler_error(string body, string expected)
    {
        var compilation = Compile(body);
        Assert.DoesNotContain(compilation.GetDiagnostics(TestContext.Current.CancellationToken),
            diagnostic => diagnostic.Severity == DiagnosticSeverity.Error);

        var problems = await Analyze(compilation);
        var error = Assert.Single(problems);
        Assert.Equal(expected, error.Id);
        Assert.Equal(DiagnosticSeverity.Error, error.Severity);
    }

    [Fact]
    public async Task An_async_local_helper_can_wait_for_workflow_operations()
    {
        var compilation = Compile("""
            async Task<int> Read() => (await flow.Receive()) switch { Paid => 1, Cancelled => 0, Void => -1 };
            return await Read();
            """);

        Assert.DoesNotContain(compilation.GetDiagnostics(TestContext.Current.CancellationToken),
            diagnostic => diagnostic.Severity == DiagnosticSeverity.Error);
        Assert.Empty(await Analyze(compilation));
    }

    [Fact]
    public async Task A_missing_receive_case_is_an_error_even_when_compiler_warnings_are_allowed()
    {
        var compilation = Compile("return (await flow.Receive()) switch { Paid => 1, Cancelled => 0 };");

        Assert.Contains(compilation.GetDiagnostics(TestContext.Current.CancellationToken),
            diagnostic => diagnostic.Id == "CS8509" && diagnostic.Severity == DiagnosticSeverity.Warning);
        var error = Assert.Single(await Analyze(compilation));
        Assert.Equal("ADW002", error.Id);
        Assert.Equal(DiagnosticSeverity.Error, error.Severity);
    }

    [Theory]
    [InlineData("public static readonly AwaitWorkflow<int, int, Signal, int> Workflow = null!;",
        "Paid => 1, _ => 0", false)]
    [InlineData("public static AwaitWorkflow<int, int, Signal, int> Workflow { get; } = null!;",
        "Paid => 1, Cancelled => 0", true)]
    public async Task Signal_helpers_next_to_a_workflow_cannot_hide_or_omit_void(
        string declaration, string cases, bool compilerWarns)
    {
        var compilation = Compile("return Decide(await flow.Receive());", $$"""
            {{declaration}}
            private static int Decide(Signal signal) => signal switch { {{cases}} };
            """);

        var compiler = compilation.GetDiagnostics(TestContext.Current.CancellationToken);
        Assert.DoesNotContain(compiler, diagnostic => diagnostic.Severity == DiagnosticSeverity.Error);
        Assert.Equal(compilerWarns, compiler.Any(diagnostic => diagnostic.Id == "CS8509"));
        var error = Assert.Single(await Analyze(compilation));
        Assert.Equal("ADW002", error.Id);
        Assert.Equal(DiagnosticSeverity.Error, error.Severity);
    }

    [Fact]
    public async Task A_class_without_a_workflow_declaration_can_use_the_same_signal_type_independently()
    {
        var compilation = Compile("await flow.Receive(); return 0;", """
            private static int Decide(Signal signal) => signal switch { Paid => 1, _ => 0 };
            """);

        Assert.Empty(await Analyze(compilation));
    }

    private static Task<ImmutableArray<Diagnostic>> Analyze(CSharpCompilation compilation) =>
        compilation.WithAnalyzers([new WorkflowAwaitAnalyzer()])
            .GetAnalyzerDiagnosticsAsync(TestContext.Current.CancellationToken);

    private static CSharpCompilation Compile(string body, string members = "")
    {
        var source = """
            using System.Threading.Tasks;
            using Akka.Durable;

            public sealed record Paid;
            public sealed record Cancelled;
            public sealed record Void;
            public readonly union Signal(Paid, Cancelled, Void);

            public static class Caller
            {
                public static async Task OrdinaryMethod() => await Task.CompletedTask;
            """ + members + """

                public static async Task<int> Run(WorkflowAwaitContext<int, int, Signal, int> flow)
                {
            """ + body + """
                }
            }
            """;
        return CSharpCompilation.Create("WorkflowCompilerProbe",
            [CSharpSyntaxTree.ParseText(source, new CSharpParseOptions(LanguageVersion.Preview),
                cancellationToken: TestContext.Current.CancellationToken)], References,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
    }
}
