using System.Collections.Immutable;
using System.Reflection;
using System.Runtime.CompilerServices;
using Akka.Serialization.V2;

namespace Akka.Durable;

internal sealed class StepEngine(
    WorkflowName name, IReadOnlyList<StepRules> steps, StepRules common,
    IReadOnlyList<Type> stepTypes, IReadOnlyList<Type> signalTypes, IReadOnlyList<Type> answerTypes,
    IReadOnlyList<Type> outcomeTypes, IEnumerable<Type> effectTypes, Func<object, object> unpackAnswer)
{
    private readonly Dictionary<Type, StepRules> _steps = steps.DistinctBy(step => step.Type).ToDictionary(step => step.Type);

    internal IEnumerable<(string Kind, Type Payload)> Surface =>
        stepTypes.Select(type => ("step", type)).Concat(signalTypes.Select(type => ("signal", type)))
            .Concat(answerTypes.Select(type => ("answer", type))).Concat(outcomeTypes.Select(type => ("outcome", type)))
            .Concat(effectTypes.Select(type => ("work", type)));

    internal bool AcceptsSignal(object signal) => signalTypes.Contains(signal.GetType());
    internal bool AcceptsStart(object step) => stepTypes.Contains(step.GetType());
    internal bool HasWake(object step) => Rules(step) is { Wait: not null } or { WakeAt: not null };

    internal static bool HasVersionedManifest(string? manifest)
    {
        if (manifest is null) return false;
        var version = manifest.LastIndexOf("-v", StringComparison.Ordinal);
        if (version < 0) return false;
        var positive = false;
        foreach (var digit in manifest.AsSpan(version + 2))
        {
            if (digit is < '0' or > '9') return false;
            positive |= digit != '0';
        }
        return positive;
    }

    internal StepEntry Enter(object step)
    {
        var rules = Rules(step);
        var work = rules.Enter?.Invoke(step) ?? [];
        foreach (var item in work)
        {
            switch (item?.Request)
            {
                case EffectRequest effect:
                    if (!effectTypes.Contains(effect.Effect.GetType()))
                        throw new InvalidOperationException(MissingEffect(rules.Type, effect.Effect.GetType()));
                    break;
                case SignalRequest signal:
                    ValidateSignalAnswer(rules, signal.Delivered, "delivered");
                    ValidateSignalAnswer(rules, signal.NotDelivered, "notDelivered");
                    break;
                default:
                    throw new InvalidOperationException($"Step {rules.Type.Name} must issue registered effects or workflow signals.");
            }
        }
        return new(work, rules.Wait?.Invoke(step), rules.WakeAt?.Invoke(step));
    }

    internal object SignalOutcome(object outcome, string argument) => answerTypes.Contains(outcome.GetType())
        ? outcome
        : throw new InvalidOperationException($"Step workflow [{name.Value}] signal {argument}: requires a case of its answer type. " +
            $"Received [{outcome.GetType()}].");

    private void ValidateSignalAnswer(StepRules rules, object? outcome, string argument)
    {
        if (outcome is null) return;
        var type = SignalOutcome(outcome, argument).GetType();
        if (!rules.Answers.ContainsKey(type))
            throw new InvalidOperationException($"Step {rules.Type.Name} has no rule for signal {argument}: {type.Name}. " +
                $"Add Answer<{type.Name}> or IgnoreAnswer<{type.Name}>.");
    }

    internal void RequireInitial(object step)
    {
        if (steps.Count == 0 || steps[0].Type != step.GetType())
            throw new InvalidOperationException($"Step workflow [{name.Value}] starts with {steps.FirstOrDefault()?.Type.Name}. " +
                $"Received {step.GetType().Name}.");
    }

    internal StepDecision Signal(object step, object signal, StepContext ctx)
    {
        if (!AcceptsSignal(signal))
            throw new ArgumentException($"{signal.GetType().Name} is not a signal for step workflow [{name.Value}].");
        var type = signal.GetType();
        return Decide(step, signal, ctx, Match(Rules(step).Signals.GetValueOrDefault(type), step, signal, ctx)
            ?? Match(common.Signals.GetValueOrDefault(type), step, signal, ctx));
    }

    internal StepDecision Answer(object step, object answer, StepContext ctx) => AnswerCase(step, unpackAnswer(answer), ctx);

    internal StepDecision AnswerCase(object step, object answer, StepContext ctx)
    {
        var type = answer.GetType();
        if (!answerTypes.Contains(type) || !Rules(step).Answers.TryGetValue(type, out var handlers))
            throw new InvalidOperationException($"Step {step.GetType().Name} has no rule for answer {type.Name}. " +
                $"Add Answer<{type.Name}> or IgnoreAnswer<{type.Name}>.");
        return Decide(step, answer, ctx, Match(handlers, step, answer, ctx));
    }

    internal StepDecision Wake(object step, StepContext ctx) => Decide(step, null, ctx, Match(Rules(step).Wakes, step, null, ctx));

    private StepRules Rules(object step) => _steps.TryGetValue(step.GetType(), out var rules) ? rules :
        throw new InvalidOperationException($"Add Step<{step.GetType().Name}> to step workflow [{name.Value}].");

    private static StepRule? Match(List<StepRule>? handlers, object step, object? message, StepContext ctx) =>
        handlers?.FirstOrDefault(candidate => candidate.When?.Invoke(step, message, ctx) != false);

    private StepDecision Decide(object step, object? message, StepContext ctx, StepRule? rule)
    {
        if (rule is null) return ctx.Ignore();
        var decision = rule.Handle(step, message, ctx);
        switch (decision.Kind)
        {
            case StepDecisionKind.Go:
                Rules(decision.Value!);
                break;
            case StepDecisionKind.Stay when decision.Value!.GetType() != step.GetType():
                throw new InvalidOperationException($"Stay requires a {step.GetType().Name} record. Use Go to enter another step.");
            case StepDecisionKind.Finish when !outcomeTypes.Contains(decision.Value!.GetType()):
                throw new InvalidOperationException($"Finish requires one of the outcomes of step workflow [{name.Value}]. " +
                    $"Received {decision.Value.GetType().Name}.");
            case StepDecisionKind.Uninitialized:
                throw new InvalidOperationException($"Step {step.GetType().Name} returned an uninitialized decision.");
        }
        return decision;
    }

    internal IEnumerable<string> FindProblems(IReadOnlyDictionary<Type, EffectRegistration<StepRunState>> effects,
        IServiceProvider? services, Func<Type, string?> manifest)
    {
        if (steps.Count == 0) yield return "Declare an initial step with Step<T>.";
        foreach (var (kind, type) in Surface)
            if (!HasVersionedManifest(manifest(type)))
                yield return $"{kind} {type.Name} needs an explicit manifest ending in -v followed by a positive integer.";

        foreach (var type in stepTypes.Where(type => !_steps.ContainsKey(type)))
            yield return $"Add Step<{type.Name}> for the step case.";
        foreach (var duplicate in steps.GroupBy(step => step.Type).Where(group => group.Count() > 1))
            yield return $"Step<{duplicate.Key.Name}> is declared more than once.";
        foreach (var problem in CheckRules(common.Signals, signalTypes, "workflow signal"))
            yield return problem;

        foreach (var effect in effects.Values)
        {
            if (services is not null && effect.MissingService(services) is { } missing)
                yield return missing;
            if (effect.GaveUp is null && (effect.Retry.Attempts is not null || effect.Guard is not null || effect.Deadline is not null))
                yield return $"Effect<{effect.EffectType.Name}> needs gaveUp: for a bounded policy, guard or deadline.";
        }

        var graph = new Dictionary<Type, Type[]>();
        foreach (var step in _steps.Values)
        {
            if (!stepTypes.Contains(step.Type))
                yield return $"Step<{step.Type.Name}> is not a case of the step protocol.";
            foreach (var problem in CheckRules(step.Signals, signalTypes, $"Step<{step.Type.Name}> signal")
                         .Concat(CheckRules(step.Answers, answerTypes, $"Step<{step.Type.Name}> answer")))
                yield return problem;
            foreach (var signal in signalTypes)
                if (!step.Signals.ContainsKey(signal) && !common.Signals.ContainsKey(signal))
                    yield return $"Step<{step.Type.Name}> needs Signal<{signal.Name}> or Ignore<{signal.Name}>.";
            if ((step.Wait is null && step.WakeAt is null) != (step.Wakes.Count == 0))
                yield return $"Step<{step.Type.Name}> must declare Wake with either wait: or wakeAt:.";
            if (Masked(step.Wakes))
                yield return $"Step<{step.Type.Name}> has a Wake after an unconditional Wake.";

            if (!RuntimeFeature.IsDynamicCodeSupported) continue;

            var issued = step.EnterMethod is { } enter ? EntityWorkTypes.IssuedBy(enter).Distinct().ToArray() : [];
            foreach (var type in issued)
            {
                if (!effects.TryGetValue(type, out var effect))
                {
                    yield return MissingEffect(step.Type, type);
                    continue;
                }
                foreach (var answer in AnswerCases(effect))
                    if (!step.Answers.ContainsKey(answer))
                        yield return $"Step<{step.Type.Name}> needs Answer<{answer.Name}> or IgnoreAnswer<{answer.Name}> for {type.Name}.";
            }

            var allCalls = ActiveRules(step).SelectMany(rule => EntityWorkTypes.CallsFrom(rule.Method!)).ToArray();
            var calls = allCalls.Where(call => call.DeclaringType == typeof(StepContext)).ToArray();
            var targets = calls.Where(call => call.Name == nameof(StepContext.Go))
                .SelectMany(call => GoTargets(call.GetGenericArguments()[0], allCalls)).Distinct().ToArray();
            graph[step.Type] = targets;
            foreach (var target in targets.Where(target => !_steps.ContainsKey(target)))
                yield return $"Step<{step.Type.Name}> goes to {target.Name}. Declare it with Step<{target.Name}>.";
            if (!step.Final && targets.Length == 0 && !calls.Any(call => call.Name == nameof(StepContext.Finish)))
                yield return $"Step<{step.Type.Name}> has no way out. Add Go or Finish, or declare final: true.";
        }

        if (steps.Count == 0 || graph.Count == 0) yield break;
        var reached = new HashSet<Type>();
        var pending = new Stack<Type>();
        pending.Push(steps[0].Type);
        while (pending.TryPop(out var type))
            if (reached.Add(type) && graph.TryGetValue(type, out var targets))
                foreach (var target in targets) pending.Push(target);
        foreach (var type in _steps.Keys.Where(type => !reached.Contains(type)))
            yield return $"Step<{type.Name}> is unreachable from the initial step {steps[0].Type.Name}.";
    }

    // An F# union case reaches Go as its union. The case factory the rule calls names the step record.
    // When the rule builds the case elsewhere, any case of the union is a possible target.
    private static IEnumerable<Type> GoTargets(Type target, IReadOnlyList<MethodBase> calls)
    {
        if (!FSharpMetadata.IsUnion(target)) return [target];
        var cases = calls.Where(call => call.DeclaringType == target)
            .Select(FSharpMetadata.CasePayload).OfType<Type>().ToArray();
        return cases.Length > 0 ? cases : FSharpMetadata.CasePayloads(target);
    }

    private IEnumerable<Type> AnswerCases(EffectRegistration<StepRunState> effect) =>
        effect.OutcomeMappers.SelectMany(mapper =>
        {
            var cases = EntityWorkTypes.CallsFrom(mapper)
                .SelectMany(call => call is MethodInfo method
                    ? method.GetParameters().Select(parameter => parameter.ParameterType).Append(method.ReturnType)
                    : [call.DeclaringType!])
                .Where(answerTypes.Contains).Distinct().ToArray();
            return cases.Length == 0 ? answerTypes : cases;
        }).Distinct();

    private IEnumerable<StepRule> ActiveRules(StepRules step) =>
        step.Signals.Values.Concat(common.Signals.Where(entry =>
                step.Signals.GetValueOrDefault(entry.Key)?.Any(rule => rule.When is null) != true).Select(entry => entry.Value))
            .Concat(step.Answers.Values).Append(step.Wakes).SelectMany(group => group).Where(rule => rule.Method is not null);

    private static IEnumerable<string> CheckRules(Dictionary<Type, List<StepRule>> rules, IReadOnlyList<Type> cases, string label)
    {
        foreach (var (type, handlers) in rules)
        {
            if (!cases.Contains(type)) yield return $"{label} {type.Name} is not a case of its protocol.";
            if (Masked(handlers)) yield return $"{label} {type.Name} has a rule after an unconditional rule.";
        }
    }

    private static bool Masked(List<StepRule> rules) => rules.Take(rules.Count - 1).Any(rule => rule.When is null);

    private static string MissingEffect(Type step, Type effect) =>
        $"Step<{step.Name}> issues {effect.Name}. Add Effect for {effect.Name} to effects:.";
}

internal sealed record StepEntry(IReadOnlyList<WorkItem> Work, TimeSpan? Wait, DateTimeOffset? WakeAt);
internal sealed record StepRunState(object? Step, Guid Entry, RunFinished? Finished, ImmutableHashSet<string> Seen)
{
    internal static readonly StepRunState Empty = new(null, Guid.Empty, null, ImmutableHashSet<string>.Empty);

    internal StepRunState Apply(IStepEvent entry) => entry switch
    {
        StepMoved move => this with { Step = move.Step, Entry = move.Entry, Seen = Add(move.SignalId) },
        StepFinished finish => this with { Finished = new RunFinished(finish.Outcome, finish.At), Seen = Add(finish.SignalId) },
        StepSignalIgnored ignored => this with { Seen = Seen.Add(ignored.SignalId) },
        _ => throw new InvalidOperationException($"Unknown step workflow event {entry.GetType()}."),
    };

    private ImmutableHashSet<string> Add(string? signalId) => signalId is null ? Seen : Seen.Add(signalId);
}

internal interface IStepEvent : IDurableEntityProtocol, IDurableJournalRecord;

[AkkaSerializable(Manifest = "durable-step-moved-v1")]
public sealed record StepMoved(
    [property: AkkaField(0)] object Step,
    [property: AkkaField(1)] Guid Entry,
    [property: AkkaField(2)] string? SignalId) : IStepEvent;

[AkkaSerializable(Manifest = "durable-step-finished-v1")]
public sealed record StepFinished(
    [property: AkkaField(0)] object Outcome,
    [property: AkkaField(1)] DateTimeOffset At,
    [property: AkkaField(2)] string? SignalId) : IStepEvent;

[AkkaSerializable(Manifest = "durable-step-signal-ignored-v1")]
internal sealed record StepSignalIgnored([property: AkkaField(0)] string SignalId) : IStepEvent;

[AkkaSerializable(Manifest = "durable-step-wake-v1")]
internal sealed record StepWake([property: AkkaField(0)] Guid Entry) : IDurableReminderPayload
{
    internal static string Key(Guid entry) => $"durable-step-wake-{entry:N}";
}

[AkkaSerializable(Manifest = "durable-step-run-view-v2", AllowEmpty = true)]
internal sealed record StepRunView(
    [property: AkkaField(0)] object? Step,
    [property: AkkaField(1)] RunFinished? Finished,
    [property: AkkaField(2)] DateTimeOffset? NextWake,
    [property: AkkaField(3)] ImmutableArray<StepPendingWork> PendingWork = default) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-step-command-v1", AllowEmpty = true)]
internal sealed record StepCommand : IDurableEntityProtocol;
