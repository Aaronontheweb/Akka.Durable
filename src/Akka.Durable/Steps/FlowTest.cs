using System.Runtime.CompilerServices;

namespace Akka.Durable.Steps;

/// <summary>Evaluate the same handlers the host uses, against supplied data and time.</summary>
public sealed class FlowTest<TInput, TOutcome>
{
    private readonly StepFlow<TInput, TOutcome> _flow;

    internal FlowTest(StepFlow<TInput, TOutcome> flow) => _flow = flow;

    public StepTest<TData, TOutcome> At<TData>(Func<Step<TData, TOutcome>> step, TData data, DateTimeOffset now = default)
    {
        if (_flow.Model is not IStepTable<TData, TOutcome> table)
            throw new ArgumentException($"Use the data type and steps from flow '{_flow.Name}'.", nameof(step));
        return new(table, table.Find(step).Step, data, new StepContext(now));
    }
}

public sealed class StepTest<TData, TOutcome>
{
    private readonly IStepTable<TData, TOutcome> _table;
    private readonly Step<TData, TOutcome> _step;
    private readonly TData _data;
    private readonly StepContext _context;

    internal StepTest(IStepTable<TData, TOutcome> table, Step<TData, TOutcome> step, TData data, StepContext context) =>
        (_table, _step, _data, _context) = (table, step, data, context);

    public StepExpectation<TData, TOutcome> Answer<TAnswer>(TAnswer answer) =>
        new(_table, _table.Answer(_step, _data, answer, _context));

    public StepExpectation<TData, TOutcome> Answer() => new(_table, _table.Answer(_step, _data, null, _context));

    public StepExpectation<TData, TOutcome> Signal<TSignal>(TSignal signal)
    {
        ArgumentNullException.ThrowIfNull(signal);
        return new(_table, _table.Signal(_step, _data, signal is IUnion union
            ? union.Value ?? throw new ArgumentException("Supply an initialized signal.", nameof(signal))
            : signal, _context));
    }
}

public sealed class StepExpectation<TData, TOutcome>
{
    private readonly IStepTable<TData, TOutcome> _table;
    private readonly Transition<TData, TOutcome> _transition;

    internal StepExpectation(IStepTable<TData, TOutcome> table, Transition<TData, TOutcome> transition) =>
        (_table, _transition) = (table, transition);

    public TData ShouldMoveTo(Func<Step<TData, TOutcome>> step)
    {
        var expected = _table.Find(step);
        if (_transition is MoveTransition<TData, TOutcome> move && _table.Find(move.Step) == expected)
            return move.Data;
        throw new InvalidOperationException($"Expected a move to '{expected.Name}', found {Describe()}.");
    }

    public TData ShouldStay() => _transition is StayTransition<TData, TOutcome> stay ? stay.Data :
        throw new InvalidOperationException($"Expected a stay, found {Describe()}.");

    public void ShouldFinish(TOutcome outcome)
    {
        if (_transition is FinishTransition<TData, TOutcome> finish && EqualityComparer<TOutcome>.Default.Equals(finish.Outcome, outcome))
            return;
        throw new InvalidOperationException($"Expected to finish with '{outcome}', found {Describe()}.");
    }

    private string Describe() => _transition switch
    {
        MoveTransition<TData, TOutcome> move => $"move to '{_table.Find(move.Step).Name}'",
        StayTransition<TData, TOutcome> => "stay",
        FinishTransition<TData, TOutcome> finish => $"finish with '{finish.Outcome}'",
        _ => "no transition",
    };
}
