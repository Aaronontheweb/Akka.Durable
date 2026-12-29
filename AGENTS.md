# Working on Akka.Durable

## Design rules

### 1. Keep ceremony to a minimum

Keep the amount of ceremony that developers must observe to a minimum.

**Developers** are the people who use this library in their application.

**Ceremony** is anything a user must write that carries no decision of theirs. Examples:

- an interface to implement on plain data;
- a method whose body is the same in every type;
- a registration that the library could work out;
- a type parameter that the compiler could infer;
- a second place to repeat a name.

**The test.** Apply it before you add or keep any public API:

- Can a user's record stay a plain record?
- Can this be one line on the definition in place of one member on every type?
- Can the library check it at host start in place of asking the user to declare it?

If the answer is yes, do that.

**The limit.** Less ceremony must never mean less safety. A mistake must still fail loudly and early: at compile time, at host start, or in the application's test suite through a check that the TestKit provides, with a message that names the line to add. It must never fail silently at run time.

A test suite check is for a mistake that only a comparison with an earlier build can find, such as a stored name that was removed or renamed. It is checked in, it runs in CI, and a deliberate break must be written into it with a reason. A mistake that the host can find alone still fails at compile time or at host start.

**An example.** An effect was a record that had to implement `IEffect<TCommand>` with a `GaveUp` method. Now an effect is a plain record, and the entity's definition has one line:

```csharp
// Before: an interface and a method on every effect.
public sealed record VerifyRecipient(string Recipient) : IEffect<InvoiceCommand>
{ public InvoiceCommand GaveUp(WorkGaveUp g) => new RecipientRejected($"directory: {g.Reason}"); }
// After: a plain record, and one argument of the entity's definition.
public sealed record VerifyRecipient(string Recipient);
GaveUp: g => new RecipientRejected($"directory: {g.Reason}"),
```

The safety stays. An entity that issues an effect and has no `GaveUp` fails at host start, or at the latest at its first `Execute`, before anything is written. The error names the argument to add.

**Samples.** The samples in `README.md` and in `docs/` follow the same rule. A reader must be able to read a sample and understand it before they adopt the library. Show a slice, not everything.

### 2. Never journal a timer or a reminder

A timer is a row in the reminder store (Akka.Reminders). That row is its only durable record. The library never writes a journal record that says a timer was set, will be set, or was cancelled. This is decided. Do not propose it again, do not design it, and do not build it. It has been proposed several times, each time to close the gap between the journal write and the reminder write.

**What the rule covers.** An entity's `Schedule` and `CancelTimer`, a workflow's wake, the wait of a retry, and any later feature that sets or removes a reminder.

**Why.**

- It is redundant. Storing a reminder is one quick write. A journal record that says "a reminder will be stored" is a second record of the same fact.
- It gives no safety. The journal and the reminder store are most likely in the same database. When the reminder cannot be stored, the journal record that would say so most likely cannot be written either.
- It costs. It adds stored record types, serializers, a settle step, recovery code and an ordering problem, on every decision that sets a timer.
- Storing a reminder is an awaited call. The caller gets a confirmation or an error back. Nothing has to be remembered in order to find out later.

**What to do when a reminder cannot be stored.** Fail the operation and send a nack to the sender. Do not hide the failure, do not retry it in secret, and do not record it for later. There is no fallback: no timer in memory, no second system, and no heartbeat that keeps an actor alive to set the timer again. When the durable timers do not work, do nothing more.

**Order.** Store a new reminder before writing the decision. If storing it fails, fail the decision before writing to the journal. Write the decision before cancelling a reminder. A failed journal write or cancel may leave an extra reminder. A step ignores a wake for an earlier entry. An entity decides a scheduled command in its current state. The reminder store is the sole durable record of a timer.

**The gap that stays.** A process can stop between the journal write and the reminder write. That gap is known and accepted in the library. It is not a reason to journal timers. Do not build a journal record for it.

**Not covered by this rule.** Work is different. A `Call` is journaled with the decision, because the service it calls runs outside the entity and has no store of its own. A timer has one: the reminder store. An application may use what the library already has: a `Call` with a retry policy, whose service stores a reminder. That is the application's decision, and it needs nothing new in the library.

## How this repository is worked on

- The default branch is `dev`. Pull requests go to `dev`.
- The guide is in `docs/`, one topic for each page. It is written in simplified technical English: short sentences, one idea in each, present tense.
- Release notes are in `RELEASE_NOTES.md`, newest first. `build.ps1` takes the version from the first heading.
- `dotnet build` and `dotnet test` build and test the whole solution. The SDK is pinned in `global.json`.

## Stored and wire formats

Every message that `DurableEntitySerializer` writes is listed in `src/Akka.Durable/WireContracts/`. Applications have this data in their journals, so the format only grows. The build and CI check the code against the two files.

- `Shipped` holds what the last published release writes. Do not edit or remove a row. The build fails with `AKKASG061` when the code no longer matches it.
- `Unshipped` holds what was added since. The build fails with `AKKASG062` until an addition is recorded.

To add a field or a message, build in Release, record it, and commit both files with the code:

```shell
dotnet tool restore
dotnet build src/Akka.Durable -c Release
dotnet akka-wire update src/Akka.Durable/Akka.Durable.csproj --dry-run
dotnet akka-wire update src/Akka.Durable/Akka.Durable.csproj
pwsh -NoProfile -File scripts/Test-WireContracts.ps1 -BaseRevision origin/dev
```

A field added to a shipped message must be nullable or have a constructor default. A format that must change in another way gets a new record with a new manifest. Keep the old record, so that old data stays readable.

The release pull request moves the rows to `Shipped` with `dotnet akka-wire promote src/Akka.Durable/Akka.Durable.csproj`. The publish workflow fails while `Unshipped` has rows.

Two things are not checked:

- The bytes that a handwritten formatter writes. The library has no handwritten formatters. If you add one, add a test that reads stored bytes.
- The members of an enum that the code casts to an integer, such as `WorkStage` in `WorkSettled.Stage`. Add members at the end only.

`StoredRecords.approved.txt` in `Akka.Durable.Tests` also lists the stored records. Update it with the same change.
