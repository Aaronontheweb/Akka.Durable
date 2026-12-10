using System.Collections.Concurrent;
using System.Collections.Immutable;
using Akka.Actor;
using Akka.Hosting;
using Akka.Persistence;
using Akka.Persistence.Journal;
using Akka.Persistence.TestKit;

namespace Akka.Durable.TestKit;

// Keep the PersistenceTestKit interceptor protocol while checking the batch before it can disappear
// into the per-event interceptors. An empty batch can fail without any actor receiving a write failure.
internal sealed class StrictTestJournal : MemoryJournal
{
    private IJournalInterceptor? _write;
    private IJournalInterceptor? _recovery;
    private IConnectionInterceptor? _connection;

    internal static ConcurrentQueue<string> EmptyWrites { get; } = new();

    internal static AkkaConfigurationBuilder Use(AkkaConfigurationBuilder builder, string plugin) =>
        builder.AddHocon($"{plugin}.class = \"{typeof(StrictTestJournal).AssemblyQualifiedName}\"", HoconAddMode.Prepend);

    protected override bool ReceivePluginInternal(object message)
    {
        switch (message)
        {
            case TestJournal.UseWriteInterceptor write:
                _write = write.Interceptor;
                break;
            case TestJournal.UseRecoveryInterceptor recovery:
                _recovery = recovery.Interceptor;
                break;
            case TestJournal.UseConnectionInterceptor connection:
                _connection = connection.Interceptor;
                break;
            default:
                return base.ReceivePluginInternal(message);
        }

        Sender.Tell(TestJournal.Ack.Instance);
        return true;
    }

    protected override async Task<IImmutableList<Exception>> WriteMessagesAsync(IEnumerable<AtomicWrite> messages,
        CancellationToken cancellationToken)
    {
        var batch = messages.ToArray();
        if (batch.Length == 0 || batch.Any(write => write.Size == 0))
        {
            var message = $"Empty persistence write in {Context.System.Name}.";
            EmptyWrites.Enqueue(message);
            throw new InvalidOperationException(message);
        }

        if (_connection is not null) await _connection.InterceptAsync();
        var results = ImmutableList.CreateBuilder<Exception>();
        foreach (var write in batch)
        {
            try
            {
                foreach (var entry in (IEnumerable<IPersistentRepresentation>)write.Payload)
                {
                    if (_write is not null) await _write.InterceptAsync(entry);
                    Add(entry);
                }

                results.Add(null!); // Akka's journal protocol uses a null entry for a successful atomic write.
            }
            catch (TestJournalRejectionException error)
            {
                results.Add(error);
            }
        }

        return results.ToImmutable();
    }

    public override async Task ReplayMessagesAsync(IActorContext context, string persistenceId, long fromSequenceNr,
        long toSequenceNr, long max, Action<IPersistentRepresentation> recoveryCallback)
    {
        if (_connection is not null) await _connection.InterceptAsync();
        if (_recovery is null)
        {
            await base.ReplayMessagesAsync(context, persistenceId, fromSequenceNr, toSequenceNr, max, recoveryCallback);
            return;
        }

        foreach (var entry in Read(persistenceId, fromSequenceNr, Math.Min(toSequenceNr, HighestSequenceNr(persistenceId)), max))
        {
            await _recovery.InterceptAsync(entry);
            recoveryCallback(entry);
        }
    }

    public override async Task<long> ReadHighestSequenceNrAsync(string persistenceId, long fromSequenceNr,
        CancellationToken cancellationToken)
    {
        if (_connection is not null) await _connection.InterceptAsync();
        return await base.ReadHighestSequenceNrAsync(persistenceId, fromSequenceNr, cancellationToken);
    }
}
