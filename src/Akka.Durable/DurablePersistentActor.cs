using Akka.Persistence;

namespace Akka.Durable;

internal abstract class DurablePersistentActor : ReceivePersistentActor
{
    private readonly Queue<Func<Task>> _actions = new();
    private bool _runningActions;

    // Start in a command or in the callback of the real write the action depends on.
    // RunTask suspends the mailbox and flushes any writes issued by the task before commands resume.
    protected void RunWhileStashing(Func<Task> action)
    {
        _actions.Enqueue(action);
        if (!_runningActions)
            RunTask(RunActions);
    }

    private async Task RunActions()
    {
        _runningActions = true;
        try
        {
            // A continuation can ask for another reminder operation. Finish it in the same
            // suspension instead of nesting RunTask or sending a message behind queued commands.
            while (_actions.TryDequeue(out var action))
                await action();
        }
        finally
        {
            _runningActions = false;
            _actions.Clear();
        }
    }
}
