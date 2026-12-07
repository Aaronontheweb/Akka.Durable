using Akka.Actor;
using Akka.Cluster.Sharding;
using Akka.Reminders;

namespace Akka.Durable;

// Owns the entity address while its persistent child is down. A command or reminder arriving
// during the delay then reaches this actor without starting another recovery.
internal sealed class EntityActivation : ReceiveActor, IWithTimers
{
    private readonly Props _props;
    private readonly EntityId _id;
    private readonly EntityTypeName _type;
    private readonly RecoveryState _recovery;
    private IActorRef? _entity;
    private bool _stopping;
    private bool _inBackoff;

    public ITimerScheduler Timers { get; set; } = null!;

    public EntityActivation(Props props, EntityId id, EntityTypeName type, RecoveryState recovery)
    {
        (_props, _id, _type, _recovery) = (props, id, type, recovery);
        Receive<RetryRecovery>(_ =>
        {
            LeaveBackoff();
            StartEntity();
        });
        Receive<Terminated>(terminated =>
        {
            if (!terminated.ActorRef.Equals(_entity)) return;
            _entity = null;
            if (_stopping || _recovery.HasRecovered)
                Context.Stop(Self);
            else
            {
                Timers.StartSingleTimer(RetryRecovery.Instance, RetryRecovery.Instance,
                    _recovery.NextDelay());
                _inBackoff = true;
                EntityMetrics.EnterRecoveryBackoff(Self, new RecoveryBackoff(_type.Value, _id.Value,
                    _recovery.Failure ?? "The entity stopped before recovery completed."));
            }
        });
        Receive<Passivate>(passivate =>
        {
            if (Sender.Equals(_entity))
                Context.Parent.Tell(passivate, Self);
        });
        Receive<StopEntity>(stop =>
        {
            _stopping = true;
            if (_entity is { } entity) entity.Forward(stop);
            else Context.Stop(Self);
        });
        ReceiveAny(message =>
        {
            if (_entity is { } entity)
                entity.Forward(message);
            // Leave reminders unacknowledged so their store can redeliver them.
            else if (message is not (ReminderEnvelope or SubscribeToState) && !Sender.Equals(Context.System.DeadLetters))
                Sender.Tell(new Status.Failure(new InvalidOperationException(
                    $"Entity [{_type.Value}/{_id.Value}] is unavailable while recovery backs off.")));
        });
    }

    protected override void PreStart() => StartEntity();

    protected override void PostStop()
    {
        LeaveBackoff();
        base.PostStop();
    }

    private void LeaveBackoff()
    {
        if (!_inBackoff) return;
        _inBackoff = false;
        EntityMetrics.LeaveRecoveryBackoff(Self);
    }

    private void StartEntity() => _entity = Context.Watch(Context.ActorOf(_props, "entity"));

    // DeathWatch can arrive before an ordinary message from the child. Record the recovery
    // phase here so termination after recovery retains the normal host lifecycle.
    internal sealed class RecoveryState
    {
        private static readonly UnboundedRetry Backoff =
            Retry.UntilAcknowledged(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(30));
        private volatile bool _hasRecovered;
        private volatile string? _failure;
        private int _failures;

        internal bool HasRecovered => _hasRecovered;
        internal string? Failure => _failure;

        internal void Begin()
        {
            _hasRecovered = false;
            _failure = null;
        }

        internal void Fail(string error)
        {
            _failure = error;
            _hasRecovered = false;
        }

        internal void Complete()
        {
            Interlocked.Exchange(ref _failures, 0);
            _hasRecovered = true;
        }

        internal TimeSpan NextDelay() => Backoff.WaitAfter(Interlocked.Increment(ref _failures));
    }

    private sealed class RetryRecovery : INoSerializationVerificationNeeded
    {
        internal static readonly RetryRecovery Instance = new();
        private RetryRecovery() { }
    }
}
