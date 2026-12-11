using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;

namespace Akka.Durable;

// Reads the closed Work.Issue<T> calls that can be found from the compiled decider.
// Dispatch through runtime delegates and work with an erased payload type are checked on issue.
internal static class EntityWorkTypes
{
    private static readonly Dictionary<short, OpCode> OpCodesByValue = typeof(OpCodes).GetFields()
        .Where(field => field.FieldType == typeof(OpCode))
        .Select(field => (OpCode)field.GetValue(null)!)
        .ToDictionary(code => code.Value);

    internal static IEnumerable<Type> IssuedBy(MethodInfo decide) =>
        CallsFrom(decide)
            .Where(target => target.DeclaringType == typeof(Work) && target.Name == nameof(Work.Issue))
            .Select(target => target.GetGenericArguments()[0])
            .Where(effect => !effect.ContainsGenericParameters && !effect.IsAbstract && effect != typeof(object));

    // slopwatch-ignore: SW002 This optional check resolves only method tokens already referenced by compiled application code.
    [UnconditionalSuppressMessage("Trimming", "IL2026",
        Justification = "The scan is for IL builds. Missing or unavailable code is validated on issue.")]
    internal static IEnumerable<MethodBase> CallsFrom(MethodInfo decide)
    {
        if (!RuntimeFeature.IsDynamicCodeSupported)
            yield break;

        var library = typeof(Work).Assembly;
        var pending = new Stack<MethodBase>();
        var seen = new HashSet<MethodBase>();
        pending.Push(decide);
        while (pending.TryPop(out var method))
        {
            if (!seen.Add(method) || method.GetMethodBody()?.GetILAsByteArray() is not { } bytes)
                continue;

            var typeArguments = method.DeclaringType?.GetGenericArguments();
            var methodArguments = method.IsGenericMethod ? method.GetGenericArguments() : null;
            for (var index = 0; index < bytes.Length;)
            {
                short value = bytes[index++];
                if (value == 0xfe) value = (short)(0xfe00 | bytes[index++]);
                var code = OpCodesByValue[value];
                var size = OperandSize(code.OperandType, bytes, index);
                if (code.OperandType == OperandType.InlineMethod &&
                    method.Module.ResolveMethod(BitConverter.ToInt32(bytes, index), typeArguments, methodArguments) is { } target)
                {
                    var owner = target.DeclaringType;
                    yield return target;
                    if (owner is not null && owner.Assembly != library &&
                        (owner.Assembly == decide.Module.Assembly || owner.Assembly.GetReferencedAssemblies().Any(reference => reference.Name == library.GetName().Name)))
                    {
                        pending.Push(target);
                    }
                }
                index += size;
            }
        }
    }

    private static int OperandSize(OperandType type, byte[] bytes, int index) => type switch
    {
        OperandType.InlineNone => 0,
        OperandType.ShortInlineBrTarget or OperandType.ShortInlineI or OperandType.ShortInlineVar => 1,
        OperandType.InlineVar => 2,
        OperandType.InlineI8 or OperandType.InlineR => 8,
        OperandType.InlineSwitch => 4 * (1 + BitConverter.ToInt32(bytes, index)),
        _ => 4,
    };
}
