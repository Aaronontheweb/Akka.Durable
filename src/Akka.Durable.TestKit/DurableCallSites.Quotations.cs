using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;

namespace Akka.Durable.TestKit;

internal sealed partial class DurableCallSites
{
    private const string QuotationType = "Microsoft.FSharp.Quotations.FSharpExpr";

    // F# stores inline quotations as metadata blobs. Read the compiler's literal arguments
    // and substitute variables for captures, then let FSharp.Core read the quotation.
    // There is no reference to FSharp.Core in TestKit or execution of any application method.
    private static Dictionary<int, ExpressionValue> ReadQuotations(Instruction[] code)
    {
        var quotations = new Dictionary<int, ExpressionValue>();
        for (var i = 6; i < code.Length; i++)
        {
            if (code[i].Operand is MethodInfo { Name: "Deserialize40", DeclaringType.FullName: QuotationType } deserialize &&
                deserialize.DeclaringType!.Assembly.GetName().Name == "FSharp.Core" &&
                ReadQuotation(code, i, deserialize) is { } expression)
                quotations.Add(code[i].Offset, expression);
        }
        return quotations;
    }

    private static ExpressionValue? ReadQuotation(Instruction[] code, int index, MethodInfo deserialize)
    {
        if (code[index - 1].Operand is not MethodInfo
                { Name: nameof(RuntimeHelpers.InitializeArray), DeclaringType: { } initializer } ||
            initializer != typeof(RuntimeHelpers) ||
            code[index - 2].Op != OpCodes.Ldtoken || code[index - 2].Operand is not FieldInfo blob ||
            (blob.Attributes & FieldAttributes.HasFieldRVA) == 0 ||
            code[index - 4].Op != OpCodes.Newarr || code[index - 4].Operand as Type != typeof(byte) ||
            IntConstant(code[index - 5]) is not > 0)
            return null;

        var expressionType = deserialize.DeclaringType!;
        var before = index - 6;
        var captured = ReadArray(code, ref before, expressionType, at =>
            at >= 2 && code[at - 1].Operand is MethodInfo { Name: "ValueWithName", IsGenericMethod: true } value &&
            value.DeclaringType == expressionType ? value.GetGenericArguments()[0] : null);
        var generic = ReadArray(code, ref before, typeof(Type), at => ReadTypeHandle(code, at - 1));
        var referenced = ReadArray(code, ref before, typeof(Type), at => ReadTypeHandle(code, at - 1));
        if (captured is null || generic is null || referenced is null || ReadTypeHandle(code, before) is not { } anchor)
            return null;

        try
        {
            var bytes = new byte[IntConstant(code[index - 5])!.Value];
            RuntimeHelpers.InitializeArray(bytes, blob.FieldHandle);
            var variable = expressionType.Assembly.GetType("Microsoft.FSharp.Quotations.FSharpVar", throwOnError: true)!;
            var makeVariable = variable.GetConstructors().Single();
            var makeExpression = expressionType.GetMethod("Var", [variable])!;
            var splices = Array.CreateInstance(expressionType, captured.Length);
            for (var i = 0; i < captured.Length; i++)
            {
                var placeholder = makeVariable.Invoke([$"capture{i}", captured[i], null]);
                splices.SetValue(makeExpression.Invoke(null, [placeholder]), i);
            }

            var quotation = deserialize.Invoke(null, [anchor, referenced, generic, splices, bytes]);
            var patterns = expressionType.Assembly.GetType("Microsoft.FSharp.Quotations.PatternsModule", throwOnError: true)!;
            var lambda = OptionValue(patterns.GetMethod("LambdaPattern")!.Invoke(null, [quotation])) as ITuple;
            if (lambda is null) return null;
            var call = OptionValue(patterns.GetMethod("CallPattern")!.Invoke(null, [lambda[1]])) as ITuple;
            if (call is null || call[1] is not MethodInfo target || OptionValue(call[0]) is not { } receiver)
                return null;

            return new ExpressionValue(target.ReturnType, target, (Type?)expressionType.GetProperty("Type")!.GetValue(receiver));
        }
        catch (TargetInvocationException)
        {
            // A newer compiler or an unavailable type can leave a quotation unresolved.
            return null;
        }
    }

    private static object? OptionValue(object? option) => option?.GetType().GetProperty("Value")?.GetValue(option);

    private static Type? ReadTypeHandle(Instruction[] code, int at) =>
        at >= 1 && code[at].Operand is MethodInfo { Name: nameof(Type.GetTypeFromHandle) } method &&
        method.DeclaringType == typeof(Type) && code[at - 1].Op == OpCodes.Ldtoken
            ? code[at - 1].Operand as Type
            : null;

    private static Type[]? ReadArray(Instruction[] code, ref int before, Type element, Func<int, Type?> readElement)
    {
        if (before < 1) return null;
        if (code[before].Operand is MethodInfo { Name: nameof(Array.Empty), IsGenericMethod: true } empty &&
            empty.DeclaringType == typeof(Array) && empty.GetGenericArguments()[0] == element)
        {
            before--;
            return [];
        }

        var members = new List<Type>();
        for (var i = before; i >= 1; i--)
        {
            if (code[i].Op == OpCodes.Newarr && code[i].Operand as Type == element)
            {
                if (IntConstant(code[i - 1]) != members.Count) return null;
                before = i - 2;
                members.Reverse();
                return [.. members];
            }
            if (code[i].Op == OpCodes.Stelem && code[i].Operand as Type == element)
            {
                if (readElement(i) is not { } member) return null;
                members.Add(member);
            }
            if (code[i].Op.FlowControl is FlowControl.Branch or FlowControl.Cond_Branch)
                break;
        }
        return null;
    }

    private static int? IntConstant(Instruction instruction) => instruction.Op.Value switch
    {
        >= 0x16 and <= 0x1e => instruction.Op.Value - 0x16, // ldc.i4.0 through ldc.i4.8
        0x1f when instruction.Operand is sbyte small => small,
        0x20 when instruction.Operand is int number => number,
        _ => null,
    };
}
