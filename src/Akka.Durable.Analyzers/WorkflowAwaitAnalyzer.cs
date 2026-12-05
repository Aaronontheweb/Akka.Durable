using System.Collections.Immutable;
using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Akka.Durable.Analyzers;

[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class WorkflowAwaitAnalyzer : DiagnosticAnalyzer
{
    private static readonly DiagnosticDescriptor OrdinaryAwait = new(
        "ADW001", "Await a durable workflow operation",
        "Await a workflow operation or call an async local function declared in this phase",
        "Akka.Durable", DiagnosticSeverity.Error, isEnabledByDefault: true);

    private static readonly DiagnosticDescriptor SignalCases = new(
        "ADW002", "Name each signal case",
        "{0}",
        "Akka.Durable", DiagnosticSeverity.Error, isEnabledByDefault: true);

    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics => [OrdinaryAwait, SignalCases];

    public override void Initialize(AnalysisContext context)
    {
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterCompilationStartAction(compilation =>
        {
            var phaseType = compilation.Compilation.GetTypeByMetadataName("Akka.Durable.WorkflowAwaitContext`4");
            var awaitType = compilation.Compilation.GetTypeByMetadataName("Akka.Durable.WorkflowAwait`1");
            var workflowType = compilation.Compilation.GetTypeByMetadataName("Akka.Durable.AwaitWorkflow`4");
            if (phaseType is null || awaitType is null || workflowType is null)
                return;

            compilation.RegisterSyntaxNodeAction(
                node => AnalyzeAwait(node, phaseType, awaitType), SyntaxKind.AwaitExpression);
            compilation.RegisterSyntaxNodeAction(
                node => AnalyzeSwitch(node, phaseType, workflowType), SyntaxKind.SwitchExpression, SyntaxKind.SwitchStatement);
        });
    }

    private static void AnalyzeAwait(SyntaxNodeAnalysisContext context, INamedTypeSymbol phaseType,
        INamedTypeSymbol awaitType)
    {
        var syntax = (AwaitExpressionSyntax)context.Node;
        var phase = EnclosingPhase(context, phaseType);
        if (phase is null)
            return;

        var operand = Unwrap(syntax.Expression);
        var operandType = context.SemanticModel.GetTypeInfo(operand, context.CancellationToken).Type;
        if (operandType is null || operandType.TypeKind == TypeKind.Error || Same(operandType.OriginalDefinition, awaitType))
            return;

        if (operand is InvocationExpressionSyntax &&
            context.SemanticModel.GetSymbolInfo(operand, context.CancellationToken).Symbol is IMethodSymbol
                { MethodKind: MethodKind.LocalFunction, IsAsync: true } local &&
            Same(FindPhase(local.ContainingSymbol, phaseType), phase))
            return;

        context.ReportDiagnostic(Diagnostic.Create(OrdinaryAwait, syntax.AwaitKeyword.GetLocation()));
    }

    private static void AnalyzeSwitch(SyntaxNodeAnalysisContext context, INamedTypeSymbol phaseType,
        INamedTypeSymbol workflowType)
    {
        var enclosing = context.SemanticModel.GetEnclosingSymbol(context.Node.SpanStart, context.CancellationToken);
        var phase = FindPhase(enclosing, phaseType);
        if (context.Node is SwitchExpressionSyntax switchExpression)
        {
            var signalType = context.SemanticModel.GetTypeInfo(switchExpression.GoverningExpression, context.CancellationToken).Type;
            if (signalType is null || signalType.TypeKind == TypeKind.Error ||
                (!IsReceive(context, switchExpression.GoverningExpression, phaseType) &&
                 phase?.Parameters.Any(parameter => HasSignal(parameter.Type, phaseType, signalType)) != true &&
                 !DeclaresSignal(enclosing?.ContainingType, workflowType, signalType)))
                return;

            foreach (var arm in switchExpression.Arms)
            {
                if (arm.WhenClause is null && IsCatchAll(context, arm.Pattern, signalType))
                    ReportCatchAll(context, arm.Pattern.GetLocation());
            }

            if (HasMissingCases(context, switchExpression))
                context.ReportDiagnostic(Diagnostic.Create(SignalCases, switchExpression.SwitchKeyword.GetLocation(),
                    "Add an arm for every workflow signal case"));
            return;
        }

        var statement = (SwitchStatementSyntax)context.Node;
        if (phase is null || !IsReceive(context, statement.Expression, phaseType) ||
            context.SemanticModel.GetTypeInfo(statement.Expression, context.CancellationToken).Type is not { } receivedType)
            return;

        foreach (var label in statement.Sections.SelectMany(section => section.Labels))
        {
            if (label is DefaultSwitchLabelSyntax ||
                label is CasePatternSwitchLabelSyntax { WhenClause: null } branch &&
                IsCatchAll(context, branch.Pattern, receivedType))
                ReportCatchAll(context, label.GetLocation());
        }
    }

    private static void ReportCatchAll(SyntaxNodeAnalysisContext context, Location location) =>
        context.ReportDiagnostic(Diagnostic.Create(SignalCases, location,
            "Replace the catch-all with explicit workflow signal cases"));

    // The C# operation's IsExhaustive can be false for a complete union switch. Use the compiler's
    // own missing-case diagnostics for this switch keyword.
    private static bool HasMissingCases(SyntaxNodeAnalysisContext context, SwitchExpressionSyntax expression) =>
        context.SemanticModel.GetDiagnostics(expression.Span, context.CancellationToken).Any(diagnostic =>
            diagnostic.Location.SourceSpan == expression.SwitchKeyword.Span &&
            diagnostic.Id is "CS8509" or "CS8655" or "CS8846" or "CS8847");

    private static bool IsReceive(SyntaxNodeAnalysisContext context, ExpressionSyntax expression, INamedTypeSymbol phaseType) =>
        Unwrap(expression) is AwaitExpressionSyntax receive &&
        context.SemanticModel.GetSymbolInfo(Unwrap(receive.Expression), context.CancellationToken).Symbol
            is IMethodSymbol { Name: "Receive" } method &&
        Same(method.ContainingType.OriginalDefinition, phaseType);

    private static bool DeclaresSignal(INamedTypeSymbol? owner, INamedTypeSymbol workflowType, ITypeSymbol signalType) =>
        owner?.GetMembers().Any(member => member switch
        {
            IFieldSymbol field => HasSignal(field.Type, workflowType, signalType),
            IPropertySymbol property => HasSignal(property.Type, workflowType, signalType),
            _ => false,
        }) == true;

    private static bool HasSignal(ITypeSymbol type, INamedTypeSymbol definition, ITypeSymbol signalType) =>
        type is INamedTypeSymbol named && Same(named.OriginalDefinition, definition) && Same(named.TypeArguments[2], signalType);

    private static bool IsCatchAll(SyntaxNodeAnalysisContext context, PatternSyntax pattern, ITypeSymbol signalType) =>
        pattern switch
        {
            DiscardPatternSyntax or VarPatternSyntax => true,
            ParenthesizedPatternSyntax grouped => IsCatchAll(context, grouped.Pattern, signalType),
            DeclarationPatternSyntax declaration => MatchesSignalType(context, declaration.Type, signalType),
            TypePatternSyntax type => MatchesSignalType(context, type.Type, signalType),
            _ => false,
        };

    private static bool MatchesSignalType(SyntaxNodeAnalysisContext context, TypeSyntax syntax, ITypeSymbol signalType)
    {
        var type = context.SemanticModel.GetTypeInfo(syntax, context.CancellationToken).Type;
        return type?.SpecialType == SpecialType.System_Object || Same(type, signalType);
    }

    private static ExpressionSyntax Unwrap(ExpressionSyntax expression)
    {
        while (expression is ParenthesizedExpressionSyntax grouped)
            expression = grouped.Expression;
        return expression;
    }

    private static IMethodSymbol? EnclosingPhase(SyntaxNodeAnalysisContext context, INamedTypeSymbol phaseType) =>
        FindPhase(context.SemanticModel.GetEnclosingSymbol(context.Node.SpanStart, context.CancellationToken), phaseType);

    private static IMethodSymbol? FindPhase(ISymbol? symbol, INamedTypeSymbol phaseType)
    {
        while (symbol is IMethodSymbol method)
        {
            if (method.Parameters.Any(parameter => Same(parameter.Type.OriginalDefinition, phaseType)))
                return method;
            symbol = method.ContainingSymbol;
        }
        return null;
    }

    private static bool Same(ISymbol? first, ISymbol second) =>
        SymbolEqualityComparer.Default.Equals(first, second);
}
