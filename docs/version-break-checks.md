# Check for stored work breaks

Part of the [Akka.Durable guide](../README.md#guide).

Add the `Aaron.Akka.Durable.TestKit` package to the application's test project. It works with any test framework. Keep the approval file and workflow histories with the test sources.

The library pins its own stored records in `StoredRecords.approved.txt`. Its test checks their manifests and numbered field types, including reminder payloads. Applications pin only their own records.

## Approve effect records and workflow keys

Reuse the application's Akka registration method. Pass the configured builder to TestKit. The check reads effect registrations and compiled workflow call sites.

```csharp
[Fact]
public void Stored_work_is_compatible() =>
    DurableSurface.Verify(ConfigureExampleAkka(), "Baselines/durable.approved.txt");
```

Here `ConfigureExampleAkka()` returns the builder after it registers the entities and workflows. It needs no running host. Entity rows list the durable entity name, effect manifest, and the outcome protocol for each mapper that is present. Workflow rows list replay keys and signatures as before.

An effect needs an explicit manifest by default. Add `[AkkaSerializable(Manifest = "name")]` to its record. If a decision still issues an effect with no handler, add the handler to the definition constructor with `effects:`. Pass `requireExplicitNames: false` to allow names derived from CLR types.

The first run writes `durable.approved.txt.received`. Review it, copy it over `durable.approved.txt`, and commit the approved file. A later change writes a new received file when the text differs. TestKit compares plain text and prints the breaking removals and additions. It uses no external snapshot package.

New entries pass the check. Review and approve them so the check protects them on later builds. Removing an approved effect or changing its outcome types fails the check. Workflow rows also check stored names and signatures. A pinned method can move when it keeps the same name and signature. Adding a pin to a method that stored its CLR name changes its identity.

After the first approval, give CI the approved file from the target branch or last release. Save that file at a separate path. For example, export the file with `git show "$BASE_SHA:tests/Baselines/durable.approved.txt"` before running the tests. Pass that path to `Verify`.

```csharp
DurableSurface.Verify(ConfigureExampleAkka(), "Baselines/durable.approved.txt",
    previousApprovedPath: previousApprovalPath);
```

This check catches a deleted line even when a registration and its approved entry disappear in the same change. The one-file check compares only the current code and the file you pass it.

For a deliberate break, replace the old row with a retirement. The failure prints a `retired:` line for each removed row. Paste the line and replace `<reason>` with an explanation of why the break is safe.

```text
retired: "invoice.read.v1" System.Int32@System.Private.CoreLib() # All requests using this operation have settled.
```

Keep the quotes around names that contain spaces. An empty reason or the placeholder fails the check. Keep retirement rows in the approval file. The received file carries them forward and keeps any old row that still needs a decision. Use a new stored name when you change the signature of a retired name. Follow the upgrade rules before retiring an entry. See [Entity versioning](entity-versioning.md) and [Workflow versioning](workflow-versioning.md).

A workflow call made from a runtime-built expression can be too dynamic to resolve. The file shows an `unresolved:` line with its call site. By default, the check fails for unresolved sites and CLR-derived workflow names. Pass a stable name to `Define` for a workflow with a CLR-derived name. Use a direct workflow call expression at that site. Add `[Durable("name")]` to pin the method.

When you pass an extra assembly, the scan looks for pinned operations. It reports a load failure when it could hide a stored name.

## Replay a recorded workflow path

First, run the path in a hosted test. Save it after the step or outcome that you want to keep. Use test data because the file contains the input and recorded answers.

```csharp
await run.Start(input, ct);
await run.WaitForOutcome(ct);
await WorkflowHistory.RecordAsync("Histories/paid.json", run, ct);
```

Commit the file once. Replay it against the current workflow with a short test. The replay returns stored answers without running service operations. Pass a workflow instance with test dependencies.

```csharp
[Theory]
[InlineData("Histories/paid.json")]
[InlineData("Histories/cancelled.json")]
public void Old_invoice_paths_replay(string path) =>
    WorkflowHistory.Replay(path, new CollectInvoice(new InvoiceServiceStub()));
```

Keep a file for each main path, including a run with work pending if that path matters to an upgrade. Replay starts at the beginning of `Run`. A key mismatch reports the step, the recorded key and the current key. The file uses JSON for payloads. Pass the same `payloadFormat` to recording and replay if a payload needs a JSON converter. Only replay files from trusted tests.

Replay uses the same step comparison as the host. The saved expression text helps explain mismatches. A change to a call argument can keep the same key, so give the new path a new workflow type name when the argument changes what the workflow does.

Use `JournalFixture` from `Aaron.Akka.Durable.TestKit.Xunit` when the change also needs a test of journal serializers or read event adapters.
