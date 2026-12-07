using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using System.Text.Json;

namespace Akka.Durable.TestKit;

/// <summary>Records a workflow path from a test run and checks it against the current workflow code.</summary>
public static class WorkflowHistory
{
    private static readonly JsonSerializerOptions FileFormat = new(JsonSerializerDefaults.Web) { WriteIndented = true };

    /// <summary>Saves the run's input and replay history. Use test data and commit the resulting file.</summary>
    public static async Task RecordAsync<TInput, TSignal, TOutcome>(string path,
        WorkflowRunRef<TInput, TSignal, TOutcome> run, CancellationToken cancellationToken = default,
        JsonSerializerOptions? payloadFormat = null)
        where TInput : notnull where TSignal : notnull where TOutcome : notnull
    {
        var history = await run.CaptureHistoryAsync(cancellationToken).ConfigureAwait(false);
        var file = new HistoryFile(1, run.Id.Value, history.WorkflowName, history.PersistenceId,
            Payload.Write(WorkValues.Decode(history.Input), payloadFormat)!,
            [.. history.Steps.Select(step => new Answer(step.Step, step.Key, step.AnswerKind,
                Payload.Write(step.ReadAnswer(), payloadFormat), step.SignalId, step.At,
                step.Children.IsDefault ? [] : step.Children, step.Attempts))],
            [.. history.Stops.Select(stop => new RunHistoryPosition(stop.Step, stop.Key))],
            history.Attempts, history.Pending, history.Finished);

        await File.WriteAllTextAsync(path, JsonSerializer.Serialize(file, FileFormat) + "\n",
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Replays a recorded path without an actor system or services. Throws on the first mismatch.</summary>
    public static void Replay<TInput, TSignal, TOutcome>(string path, WorkflowBase<TInput, TSignal, TOutcome> workflow,
        JsonSerializerOptions? payloadFormat = null)
        where TInput : notnull where TSignal : notnull where TOutcome : notnull
    {
        var history = JsonSerializer.Deserialize<HistoryFile>(File.ReadAllText(path), FileFormat);
        if (history is not { Version: 1 })
            throw new InvalidDataException($"Unsupported workflow history format in '{path}'.");

        var journal = new RecordedJournal(history, payloadFormat);
        var replay = new WorkflowReplay(journal);
        var context = new WorkflowContext<TSignal>(new WorkflowId(history.Id), new WorkflowTypeName(history.WorkflowName),
            history.PersistenceId, replay);
        var input = history.Input.Read(payloadFormat);
        if (input is not TInput typed)
            throw new InvalidDataException($"History '{path}' contains input '{input?.GetType()}', expected '{typeof(TInput)}'.");

        var finished = workflow.Replay(typed, context, out _);
        var pending = replay.Pending;
        foreach (var attempt in history.Attempts)
        {
            var current = pending?.Step == attempt.Step ? pending
                : replay.ActiveCalls.FirstOrDefault(call => call.Step == attempt.Step);
            if (!attempt.Key.Matches(current?.Key))
                throw new WorkflowReplayException(attempt.Step, attempt.Key, current?.Key ?? pending?.Key);
        }

        if (history.Pending is { } recorded && (pending?.Step != recorded.Step || !recorded.Key.Matches(pending.Key)))
            throw new WorkflowReplayException(recorded.Step, recorded.Key, pending?.Key);
        if (history.Finished && !finished)
            throw new WorkflowReplayException(pending?.Step ?? replay.NextStep, null, pending?.Key);
    }

    private sealed record HistoryFile(int Version, string Id, string WorkflowName, string PersistenceId,
        Payload Input, Answer[] Steps, RunHistoryPosition[] Stops, ImmutableArray<RunHistoryPosition> Attempts,
        RunHistoryPosition? Pending, bool Finished);

    private sealed record Answer(int Step, WorkflowStepKey Key, WorkflowAnswerKind Kind, Payload? Payload,
        string? SignalId, DateTimeOffset At, ImmutableArray<string> Children, int? Attempts);

    private sealed record Payload(string Type, JsonElement? Value, Payload? UnionCase = null)
    {
        internal static Payload? Write(object? value, JsonSerializerOptions? format)
        {
            if (value is null) return null;
            var type = value.GetType();
            return value is IUnion union
                ? new Payload(type.AssemblyQualifiedName!, null, Write(union.Value, format))
                : new Payload(type.AssemblyQualifiedName!, JsonSerializer.SerializeToElement(value, type, format));
        }

        internal object? Read(JsonSerializerOptions? format)
        {
            var type = System.Type.GetType(Type, throwOnError: false)
                ?? throw new InvalidDataException($"Workflow history payload type '{Type}' cannot be found.");
            if (UnionCase is null) return Value?.Deserialize(type, format);
            var value = UnionCase.Read(format)
                ?? throw new InvalidDataException($"Workflow history union '{Type}' has no case value.");
            var constructor = type.GetConstructor([value.GetType()])
                ?? throw new InvalidDataException($"Workflow history union '{Type}' no longer accepts '{value.GetType()}'.");
            return constructor.Invoke([value]);
        }
    }

    private sealed class RecordedJournal(HistoryFile history, JsonSerializerOptions? format) : IWorkflowJournal
    {
        private readonly Dictionary<int, Answer> _answers = history.Steps.ToDictionary(step => step.Step);
        private readonly Dictionary<int, RunHistoryPosition> _stops = history.Stops.ToDictionary(stop => stop.Step);
        private readonly RunHistoryPosition[] _steps = history.Steps.Select(step => new RunHistoryPosition(step.Step, step.Key))
            .Concat(history.Stops).OrderBy(step => step.Step).ToArray();

        public StoredWorkflowStep? Read(int step) => _answers.TryGetValue(step, out var entry)
            ? new StoredWorkflowStep(step, entry.Key, entry.Kind, SignalId: entry.SignalId, At: entry.At,
                Children: entry.Children, Attempts: entry.Attempts).WithAnswer(entry.Payload?.Read(format))
            : null;

        public RunStepChange? ReadStop(int step) => _stops.TryGetValue(step, out var entry)
            ? new RunStepChange(step, RunStepChange.StopCall, entry.Key)
            : null;

        public (int Step, WorkflowStepKey Key)? NextRecordedAfter(int step) =>
            _steps.FirstOrDefault(entry => entry.Step > step) is { } entry ? (entry.Step, entry.Key) : null;
    }
}
