using System.Threading.Channels;

namespace Akka.Durable;

/// <summary>Starts an async workflow that lives in the current process.</summary>
public static class TemporaryWorkflow
{
    /// <summary>Runs an async body with a bounded inbox for signals sent from the same process.</summary>
    /// <remarks>
    /// The body starts on the caller's thread and runs until its first incomplete await. Pass the host's
    /// shutdown token to request cooperative cancellation. Each call starts a fresh run.
    /// </remarks>
    /// <param name="run">The async body whose return value becomes the run's result.</param>
    /// <param name="cancellationToken">The lifetime token supplied to the body and its signal waits.</param>
    /// <param name="signalCapacity">The maximum number of signals that can be buffered. Must be positive.</param>
    public static TemporaryWorkflowRun<TSignal, TResult> Start<TSignal, TResult>(
        Func<TemporaryWorkflowContext<TSignal>, Task<TResult>> run,
        CancellationToken cancellationToken = default,
        int signalCapacity = 32)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(signalCapacity);

        var signals = Channel.CreateBounded<TSignal>(signalCapacity);
        var completion = Execute(run, signals, cancellationToken);
        return new TemporaryWorkflowRun<TSignal, TResult>(signals.Writer, cancellationToken, completion);
    }

    private static async Task<TResult> Execute<TSignal, TResult>(
        Func<TemporaryWorkflowContext<TSignal>, Task<TResult>> run,
        Channel<TSignal> signals,
        CancellationToken cancellationToken)
    {
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            var result = await run(new TemporaryWorkflowContext<TSignal>(signals.Reader, cancellationToken))
                .ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            return result;
        }
        finally
        {
            signals.Writer.TryComplete();
            while (signals.Reader.TryRead(out _))
            {
                // Release buffered signals even when a caller keeps the completed run handle.
            }
        }
    }
}

/// <summary>The result and signal inbox of one run in the current process.</summary>
public sealed class TemporaryWorkflowRun<TSignal, TResult>
{
    private readonly ChannelWriter<TSignal> _signals;
    private readonly CancellationToken _cancellationToken;

    internal TemporaryWorkflowRun(
        ChannelWriter<TSignal> signals, CancellationToken cancellationToken, Task<TResult> completion)
    {
        _signals = signals;
        _cancellationToken = cancellationToken;
        Completion = completion;
    }

    /// <summary>Completes with the body's result, cancellation or exception after the inbox is cleared.</summary>
    public Task<TResult> Completion { get; }

    /// <summary>
    /// Enqueues a signal in memory. Returns false if the buffer is full, the lifetime token is canceled,
    /// or the body has finished. An accepted signal may remain unread when the run ends.
    /// </summary>
    public bool TrySignal(TSignal signal) => !_cancellationToken.IsCancellationRequested && _signals.TryWrite(signal);
}

/// <summary>The signal receiver and lifetime token available inside a temporary workflow.</summary>
public sealed class TemporaryWorkflowContext<TSignal>
{
    private readonly ChannelReader<TSignal> _signals;

    internal TemporaryWorkflowContext(ChannelReader<TSignal> signals, CancellationToken cancellationToken)
    {
        _signals = signals;
        CancellationToken = cancellationToken;
    }

    /// <summary>Pass this token to I/O and delays so they can stop when the run is canceled.</summary>
    public CancellationToken CancellationToken { get; }

    /// <summary>Waits for the next signal in arrival order, or for cancellation of the lifetime token.</summary>
    public ValueTask<TSignal> ReceiveAsync() => _signals.ReadAsync(CancellationToken);
}
