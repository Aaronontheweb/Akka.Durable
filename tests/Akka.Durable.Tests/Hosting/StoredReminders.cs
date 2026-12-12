using Akka.Actor;
using Akka.Reminders;

namespace Akka.Durable.Tests.Hosting;

/// <summary>
/// The delivery of a stored reminder, without the clock: the way Akka.Reminders hands a due reminder to the
/// library's resolver, which starts the entity if it is not running. A spec that does this sends the workflow nothing
/// of its own: the message is the one the workflow stored.
/// </summary>
internal static class StoredReminders
{
    public static void Deliver(ActorSystem system, ScheduledReminder stored) => stored.Deliver(system);

    public static void Deliver(this ScheduledReminder stored, ActorSystem system)
    {
        var envelope = new ReminderEnvelope(stored.Entity, stored.Key, stored.DueTimeUtc, stored.Deadline, stored.Message);
        new DurableEntityReminderResolver(system).DeliverReminder(stored.Entity, envelope);
    }
}
