using System.Collections.Immutable;
using System.Linq.Expressions;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;

namespace Akka.Durable.TestKit;

// Abstract interpretation of the pieces of IL that build call expressions and method groups.
// Unknown values stay unknown. In particular, a method token used in an argument expression
// cannot stand in for the service method at the root of the call.
internal sealed partial class DurableCallSites(HashSet<Assembly> applicationAssemblies,
    Action<MethodInfo, Type?> add, Action<string> unresolved)
{
    private static readonly Assembly DurableAssembly = typeof(WorkItem).Assembly;
    private static readonly string DurableAssemblyName = DurableAssembly.GetName().Name!;
    private static readonly Dictionary<short, OpCode> OpCodesByValue = typeof(OpCodes).GetFields()
        .Where(field => field.FieldType == typeof(OpCode)).Select(field => (OpCode)field.GetValue(null)!)
        .ToDictionary(op => op.Value);
    private static readonly object Unknown = new();
    private static readonly object Null = new();
    private static readonly ImmutableHashSet<object> UnknownValue = ImmutableHashSet.Create(Unknown);
    private static readonly ImmutableHashSet<object> NullValue = ImmutableHashSet.Create(Null);

    private readonly Queue<(MethodBase Method, MethodBase Owner)> _pending = new();
    private readonly HashSet<MethodBase> _visited = [];
    private readonly Dictionary<MethodBase, int> _callSiteCounts = new();

    internal void Scan(IEnumerable<MethodBase> roots)
    {
        foreach (var root in roots) _pending.Enqueue((root, root));
        while (_pending.TryDequeue(out var item))
        {
            if (!_visited.Add(item.Method)) continue;
            var body = item.Method.GetMethodBody();
            if (body is null) continue;

            var machine = item.Method.CustomAttributes.FirstOrDefault(attribute =>
                typeof(StateMachineAttribute).IsAssignableFrom(attribute.AttributeType));
            if (machine?.ConstructorArguments is [{ Value: Type stateMachine }] &&
                stateMachine.GetMethod("MoveNext", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic) is { } next)
                _pending.Enqueue((next, item.Method));

            var code = ReadCode(item.Method, body);
            foreach (var instruction in code)
            {
                if (instruction.Operand is MethodBase target && IsApplication(target.Module.Assembly) &&
                    IsCallOrDelegate(instruction.Op))
                {
                    applicationAssemblies.Add(target.Module.Assembly);
                    var declaring = target.DeclaringType;
                    var closure = declaring?.BaseType?.IsGenericType == true &&
                        declaring.BaseType.GetGenericTypeDefinition().FullName == "Microsoft.FSharp.Core.FSharpFunc`2";
                    _pending.Enqueue((target, closure || declaring?.IsDefined(typeof(CompilerGeneratedAttribute)) == true ||
                        target.Name.Contains('<') ? item.Owner : target));
                    if (closure && target is ConstructorInfo &&
                        declaring!.GetMethod("Invoke", BindingFlags.Instance | BindingFlags.Public | BindingFlags.DeclaredOnly) is { } invoke)
                        _pending.Enqueue((invoke, item.Owner));
                }
            }

            if (code.Any(instruction => instruction.Operand is MethodInfo target && IsDurableApi(target)))
                Inspect(item.Owner, code, body);
        }
    }

    private bool IsApplication(Assembly assembly) =>
        assembly != DurableAssembly &&
        (applicationAssemblies.Contains(assembly) ||
            (assembly.GetName().Name != "Akka.Durable.FSharp" &&
                assembly.GetReferencedAssemblies().Any(reference => reference.Name == DurableAssemblyName ||
                    reference.Name == "Akka.Durable.FSharp")));

    private static bool IsCallOrDelegate(OpCode op) => op == OpCodes.Call || op == OpCodes.Callvirt ||
        op == OpCodes.Newobj || op == OpCodes.Ldftn || op == OpCodes.Ldvirtftn;

    private static bool IsDurableApi(MethodInfo method)
    {
        var type = method.DeclaringType!;
        if (type.IsGenericType) type = type.GetGenericTypeDefinition();
        return type == typeof(Work<,,>) ||
            (type == typeof(WorkflowContext<>) && method.Name is "Call" or "Start" or "Work") ||
            (IsFSharpContext(type) && method.Name is "Call" or "Start");
    }

    internal static bool IsFSharpContext(Type type) =>
        type.IsGenericType && type.GetGenericTypeDefinition().FullName == "Akka.Durable.FSharp.FSharpWorkflowContext`1";

    private void Inspect(MethodBase owner, Instruction[] code, MethodBody body)
    {
        if (code.Length == 0) return;
        var states = Analyze(code, body);
        for (var index = 0; index < code.Length; index++)
        {
            if (states[index] is not { } state || code[index].Operand is not MethodInfo target || !IsDurableApi(target))
                continue;
            var site = _callSiteCounts[owner] = _callSiteCounts.GetValueOrDefault(owner) + 1;
            var parameters = target.GetParameters();
            var args = state.Stack.Skip(state.Stack.Count - parameters.Length).ToArray();
            for (var parameter = 0; parameter < parameters.Length; parameter++)
            {
                var definition = parameters[parameter];
                var parameterType = definition.ParameterType;
                var expression = IsExpression(parameterType);
                var continuation = target.DeclaringType?.GetGenericTypeDefinition() == typeof(Work<,,>) &&
                    definition.Name is "then" or "gaveUp" or "while";
                if (!expression && !continuation) continue;

                var missing = false;
                foreach (var value in args[parameter])
                {
                    if (continuation && value == Null) continue;
                    if (continuation && value is MethodInfo method && method.IsStatic && !method.Name.Contains('<'))
                        add(method, null);
                    else if (expression && value is ExpressionValue { Call: { } call } tree &&
                             (target.IsStatic && target.Name == "Call" ? target.GetGenericArguments()[0] : tree.Receiver) is { } service)
                        add(call, service);
                    else
                        missing = true;
                }
                if (missing)
                    unresolved($"{DurableSurface.Display(owner)} call site {site} ({target.Name}, {definition.Name})");
            }
        }
    }

    private Frame?[] Analyze(Instruction[] code, MethodBody body)
    {
        var cachedGroups = CachedMethodGroups(code);
        var quotations = ReadQuotations(code);
        var offsets = code.Select((instruction, index) => (instruction.Offset, index))
            .ToDictionary(pair => pair.Offset, pair => pair.index);
        var states = new Frame?[code.Length];
        var queue = new Queue<int>();
        var locals = Enumerable.Repeat(UnknownValue, body.LocalVariables.Count).ToArray();
        AddState(0, new Frame([], locals));
        foreach (var handler in body.ExceptionHandlingClauses)
        {
            var exceptionOnStack = handler.Flags is ExceptionHandlingClauseOptions.Clause or ExceptionHandlingClauseOptions.Filter;
            AddState(offsets[handler.HandlerOffset], new Frame(exceptionOnStack ? [UnknownValue] : [], locals));
            if (handler.Flags == ExceptionHandlingClauseOptions.Filter)
                AddState(offsets[handler.FilterOffset], new Frame([UnknownValue], locals));
        }

        while (queue.TryDequeue(out var index))
        {
            var frame = states[index]!.Copy();
            var instruction = code[index];
            if (quotations.TryGetValue(instruction.Offset, out var quotation))
            {
                for (var argument = 0; argument < 5; argument++) frame.Pop();
                frame.Stack.Add(ImmutableHashSet.Create<object>(quotation));
            }
            else
            {
                Execute(frame, instruction, cachedGroups);
            }
            if (instruction.Op == OpCodes.Leave || instruction.Op == OpCodes.Leave_S)
                frame.Stack.Clear();

            var flow = instruction.Op.FlowControl;
            if (flow is FlowControl.Branch or FlowControl.Cond_Branch)
            {
                if (instruction.Operand is int branch) AddState(offsets[branch], frame);
                if (instruction.Operand is int[] branches)
                    foreach (var offset in branches) AddState(offsets[offset], frame);
            }
            if (flow is not (FlowControl.Branch or FlowControl.Return or FlowControl.Throw) && index + 1 < code.Length)
                AddState(index + 1, frame);
        }

        return states;

        void AddState(int index, Frame incoming)
        {
            if (states[index] is { } existing)
            {
                if (!existing.Merge(incoming)) return;
            }
            else
            {
                states[index] = incoming.Copy();
            }
            queue.Enqueue(index);
        }
    }

    private static Dictionary<FieldInfo, MethodBase> CachedMethodGroups(Instruction[] code)
    {
        var fields = new Dictionary<FieldInfo, MethodBase>();
        // Roslyn caches a named method group's delegate in a generated static field.
        // ldftn, newobj, dup, stsfld is the initialization side of the cache.
        for (var i = 3; i < code.Length; i++)
        {
            if (code[i].Op == OpCodes.Stsfld && code[i].Operand is FieldInfo field &&
                field.DeclaringType?.IsDefined(typeof(CompilerGeneratedAttribute)) == true &&
                code[i - 1].Op == OpCodes.Dup && code[i - 2].Op == OpCodes.Newobj &&
                code[i - 3].Op == OpCodes.Ldftn && code[i - 3].Operand is MethodBase method)
                fields[field] = method;
        }
        return fields;
    }

    private void Execute(Frame frame, Instruction instruction, Dictionary<FieldInfo, MethodBase> cachedGroups)
    {
        var op = instruction.Op;
        if (op == OpCodes.Dup)
        {
            frame.Stack.Add(frame.Stack[^1]);
            return;
        }
        if (op == OpCodes.Ldnull)
        {
            frame.Stack.Add(NullValue);
            return;
        }
        if (op == OpCodes.Ldtoken || op == OpCodes.Ldftn || op == OpCodes.Ldvirtftn)
        {
            if (op == OpCodes.Ldvirtftn) frame.Pop();
            frame.Stack.Add(ImmutableHashSet.Create(instruction.Operand ?? Unknown));
            return;
        }
        if (op == OpCodes.Ldsfld && instruction.Operand is FieldInfo field)
        {
            if (cachedGroups.TryGetValue(field, out var group))
                frame.Stack.Add(ImmutableHashSet.Create<object>(group));
            else
                frame.Stack.Add(ReadField(field));
            return;
        }
        var load = LocalIndex(op, instruction.Operand, OpCodes.Ldloc, OpCodes.Ldloc_S,
            OpCodes.Ldloc_0, OpCodes.Ldloc_1, OpCodes.Ldloc_2, OpCodes.Ldloc_3);
        if (load >= 0)
        {
            frame.Stack.Add(frame.Locals[load]);
            return;
        }
        var store = LocalIndex(op, instruction.Operand, OpCodes.Stloc, OpCodes.Stloc_S,
            OpCodes.Stloc_0, OpCodes.Stloc_1, OpCodes.Stloc_2, OpCodes.Stloc_3);
        if (store >= 0)
        {
            frame.Locals[store] = frame.Pop();
            return;
        }
        if (op == OpCodes.Castclass || op == OpCodes.Box || op == OpCodes.Unbox_Any) return;
        if ((op == OpCodes.Call || op == OpCodes.Callvirt || op == OpCodes.Newobj) && instruction.Operand is MethodBase method)
        {
            var args = new ImmutableHashSet<object>[method.GetParameters().Length];
            for (var i = args.Length - 1; i >= 0; i--) args[i] = frame.Pop();
            if (!method.IsStatic && op != OpCodes.Newobj) frame.Pop();
            if (op == OpCodes.Newobj || method is MethodInfo { ReturnType: { } returns } && returns != typeof(void))
                frame.Stack.Add(CallValue(method, args));
            return;
        }

        var pops = op.StackBehaviourPop.ToString();
        if (pops.StartsWith("Pop", StringComparison.Ordinal) && pops != "Pop0")
            foreach (var _ in pops.Split('_')) frame.Pop();
        var pushes = op.StackBehaviourPush.ToString();
        if (pushes.StartsWith("Push", StringComparison.Ordinal) && pushes != "Push0")
            foreach (var _ in pushes.Split('_')) frame.Stack.Add(UnknownValue);
    }

    private static int LocalIndex(OpCode op, object? operand, OpCode longForm, OpCode shortForm,
        OpCode zero, OpCode one, OpCode two, OpCode three)
    {
        if (op == longForm || op == shortForm) return (int)operand!;
        if (op == zero) return 0;
        if (op == one) return 1;
        if (op == two) return 2;
        return op == three ? 3 : -1;
    }

    private ImmutableHashSet<object> CallValue(MethodBase method, ImmutableHashSet<object>[] args)
    {
        var type = method.DeclaringType;
        if (method is ConstructorInfo && type?.IsSubclassOf(typeof(MulticastDelegate)) == true)
            return args[1];
        if (method.Name is nameof(MethodBase.GetMethodFromHandle) or nameof(FieldInfo.GetFieldFromHandle) or nameof(Type.GetTypeFromHandle) &&
            (type == typeof(MethodBase) || type == typeof(FieldInfo) || type == typeof(Type)))
            return args[0];
        if (type?.FullName == QuotationType && method.Name == "Cast") return args[0];
        if (type != typeof(Expression))
            return method is MethodInfo factory && factory.IsStatic && IsExpression(factory.ReturnType)
                ? ReadFactory(factory)
                : UnknownValue;

        return method.Name switch
        {
            nameof(Expression.Lambda) => args[0],
            nameof(Expression.Call) => ExpressionCall(method, args),
            nameof(Expression.Field) => Select(args[1], value => value is FieldInfo field ? new ExpressionValue(field.FieldType) : Unknown),
            nameof(Expression.Property) => Select(args[1], value => value is MethodInfo getter ? new ExpressionValue(getter.ReturnType) : Unknown),
            nameof(Expression.Parameter) => Select(args[0], value => value is Type parameter ? new ExpressionValue(parameter) : Unknown),
            nameof(Expression.Constant) when args.Length == 2 =>
                Select(args[1], value => value is Type constant ? new ExpressionValue(constant) : Unknown),
            nameof(Expression.Convert) or nameof(Expression.ConvertChecked) => args[0].SelectMany(value => args[1].Select(target =>
                target is Type converted && value is ExpressionValue tree ? tree with { Type = converted } : Unknown)).ToImmutableHashSet(),
            _ => UnknownValue,
        };
    }

    private static ImmutableHashSet<object> ExpressionCall(MethodBase factory, ImmutableHashSet<object>[] args)
    {
        var parameters = factory.GetParameters();
        var methodIndex = Array.FindIndex(parameters, parameter => parameter.ParameterType == typeof(MethodInfo));
        if (methodIndex < 0) return UnknownValue;
        var receiver = methodIndex > 0 && parameters[0].ParameterType == typeof(Expression) ? args[0] : NullValue;

        return args[methodIndex].SelectMany(method => receiver.Select(value =>
            method is MethodInfo target && value is ExpressionValue instance
                ? new ExpressionValue(target.ReturnType, target, instance.Type)
                : Unknown)).ToImmutableHashSet();
    }

    private readonly Dictionary<MemberInfo, ImmutableHashSet<object>> _constants = new();

    private static bool IsExpression(Type type) => typeof(LambdaExpression).IsAssignableFrom(type) ||
        type.FullName?.StartsWith(QuotationType, StringComparison.Ordinal) == true;

    private ImmutableHashSet<object> ReadField(FieldInfo field)
    {
        if (!field.IsInitOnly || !IsExpression(field.FieldType) ||
            !IsApplication(field.Module.Assembly) || field.DeclaringType?.TypeInitializer is not { } initializer)
            return UnknownValue;
        return ReadConstant(field, initializer, instruction =>
            instruction.Op == OpCodes.Stsfld && Equals(instruction.Operand, field));
    }

    private ImmutableHashSet<object> ReadFactory(MethodInfo method) =>
        IsApplication(method.Module.Assembly)
            ? ReadConstant(method, method, instruction => instruction.Op == OpCodes.Ret)
            : UnknownValue;

    private ImmutableHashSet<object> ReadConstant(MemberInfo key, MethodBase method, Func<Instruction, bool> writes)
    {
        if (_constants.TryGetValue(key, out var cached)) return cached;
        if (method.GetMethodBody() is not { } body) return UnknownValue;
        _constants.Add(key, UnknownValue); // Break cycles through other fields or factories.
        var code = ReadCode(method, body);
        if (!code.Any(writes)) return UnknownValue;
        var states = Analyze(code, body);
        var values = code.Select((instruction, index) => (instruction, index))
            .Where(pair => writes(pair.instruction) && states[pair.index]?.Stack.Count > 0)
            .SelectMany(pair => states[pair.index]!.Stack[^1]).ToImmutableHashSet();
        return _constants[key] = values.Count == 0 ? UnknownValue : values;
    }

    private static ImmutableHashSet<object> Select(ImmutableHashSet<object> values, Func<object, object> map) =>
        values.Select(map).ToImmutableHashSet();

    private static Instruction[] ReadCode(MethodBase method, MethodBody body)
    {
        var declaringArguments = method.DeclaringType?.GetGenericArguments();
        var methodArguments = method.IsGenericMethod ? method.GetGenericArguments() : null;
        using var bytes = new MemoryStream(body.GetILAsByteArray()!);
        using var reader = new BinaryReader(bytes);
        var result = new List<Instruction>();
        while (bytes.Position < bytes.Length)
        {
            var offset = (int)bytes.Position;
            var prefix = reader.ReadByte();
            var op = OpCodesByValue[prefix == 0xfe ? unchecked((short)(0xfe00 | reader.ReadByte())) : prefix];
            object? operand = op.OperandType switch
            {
                OperandType.InlineNone => null,
                OperandType.ShortInlineVar => (int)reader.ReadByte(),
                OperandType.InlineVar => (int)reader.ReadUInt16(),
                OperandType.ShortInlineI => reader.ReadSByte(),
                OperandType.InlineI or OperandType.InlineSig or OperandType.InlineString => reader.ReadInt32(),
                OperandType.InlineI8 => reader.ReadInt64(),
                OperandType.ShortInlineR => reader.ReadSingle(),
                OperandType.InlineR => reader.ReadDouble(),
                OperandType.ShortInlineBrTarget => reader.ReadSByte() + (int)bytes.Position,
                OperandType.InlineBrTarget => reader.ReadInt32() + (int)bytes.Position,
                OperandType.InlineSwitch => ReadSwitch(reader),
                OperandType.InlineField or OperandType.InlineTok or OperandType.InlineType or OperandType.InlineMethod =>
                    method.Module.ResolveMember(reader.ReadInt32(), declaringArguments, methodArguments),
                _ => throw new InvalidOperationException($"Cannot read {op} in {DurableSurface.Display(method)}."),
            };
            result.Add(new Instruction(offset, op, operand));
        }
        return [.. result];
    }

    private static int[] ReadSwitch(BinaryReader reader)
    {
        var targets = new int[reader.ReadInt32()];
        for (var i = 0; i < targets.Length; i++) targets[i] = reader.ReadInt32();
        var end = (int)reader.BaseStream.Position;
        for (var i = 0; i < targets.Length; i++) targets[i] += end;
        return targets;
    }

    private sealed record Instruction(int Offset, OpCode Op, object? Operand);
    private sealed record ExpressionValue(Type? Type, MethodInfo? Call = null, Type? Receiver = null);

    private sealed class Frame(List<ImmutableHashSet<object>> stack, ImmutableHashSet<object>[] locals)
    {
        internal List<ImmutableHashSet<object>> Stack { get; } = stack;
        internal ImmutableHashSet<object>[] Locals { get; } = locals;

        internal ImmutableHashSet<object> Pop()
        {
            var value = Stack[^1];
            Stack.RemoveAt(Stack.Count - 1);
            return value;
        }

        internal Frame Copy() => new([.. Stack], [.. Locals]);

        internal bool Merge(Frame other)
        {
            var changed = false;
            for (var i = 0; i < Stack.Count; i++)
                Stack[i] = Join(Stack[i], other.Stack[i], ref changed);
            for (var i = 0; i < Locals.Length; i++)
                Locals[i] = Join(Locals[i], other.Locals[i], ref changed);
            return changed;
        }

        private static ImmutableHashSet<object> Join(ImmutableHashSet<object> left, ImmutableHashSet<object> right, ref bool changed)
        {
            var values = left.Union(right);
            changed |= values.Count != left.Count;
            return values;
        }
    }
}
