namespace Akka.Durable;

/// <summary>
/// Marks every record that Akka.Durable itself writes to a journal or a snapshot store: records for an entity's
/// work, workflow events and an entity's snapshot envelope.
/// </summary>
/// <remarks>
/// <para>A reader of the journal, such as a projection or a migration tool, finds the library's records with one type
/// test: <c>if (entry is IDurableJournalRecord) continue;</c>. Your own events never carry it.</para>
/// <para>The public stored work records support read event adapters. Other records are internal.</para>
/// </remarks>
public interface IDurableJournalRecord;

/// <summary>A library-owned payload stored by Akka.Reminders.</summary>
internal interface IDurableReminderPayload : IDurableEntityProtocol;
