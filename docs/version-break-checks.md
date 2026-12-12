# Check for stored work breaks

Part of the [Akka.Durable guide](../README.md#guide).

Add the `Aaron.Akka.Durable.TestKit` package to the application's test project. It works with any test framework. Keep the approval file with the test sources.

The library pins its own stored records in `StoredRecords.approved.txt`. Its test checks their manifests and numbered field types, including reminder payloads. Applications pin only their own records.

## Approve effect records and step workflow payloads

Reuse the application's Akka registration method. Pass the configured builder to TestKit. The check reads effect registrations and step workflow definitions.

```csharp
[Fact]
public void Stored_work_is_compatible() =>
    DurableSurface.Verify(ConfigureExampleAkka(), "Baselines/durable.approved.txt");
```

Here `ConfigureExampleAkka()` returns the builder after it registers the entities and workflows. It needs no running host. Entity rows list the durable entity name, effect manifest, and the outcome protocol for each mapper that is present. Workflow rows list the name and manifests of the step, signal, answer, outcome and effect records.

An effect needs an explicit manifest by default. Add `[AkkaSerializable(Manifest = "name")]` to its record. If a decision still issues an effect with no handler, add the handler to the definition constructor with `effects:`. Pass `requireExplicitNames: false` to allow names derived from CLR types.

The first run writes `durable.approved.txt.received`. Review it, copy it over `durable.approved.txt`, and commit the approved file. A later change writes a new received file when the text differs. TestKit compares plain text and prints the breaking removals and additions. It uses no external snapshot package.

New entries pass the check. Review and approve them so the check protects them on later builds. Removing an approved effect or changing its outcome types fails the check. Removing an approved workflow manifest also fails the check.

After the first approval, give CI the approved file from the target branch or last release. Save that file at a separate path. For example, export the file with `git show "$BASE_SHA:tests/Baselines/durable.approved.txt"` before running the tests. Pass that path to `Verify`.

```csharp
DurableSurface.Verify(ConfigureExampleAkka(), "Baselines/durable.approved.txt",
    previousApprovedPath: previousApprovalPath);
```

This check catches a deleted line even when a registration and its approved entry disappear in the same change. The one-file check compares only the current code and the file you pass it.

For a deliberate break, replace the old row with a retirement. The failure prints a `retired:` line for each removed row. Paste the line and replace `<reason>` with an explanation of why the break is safe.

```text
retired: "invoice-read-v1" answer=Example.InvoiceAnswer; gaveUp=- # All requests using this effect have settled.
```

Keep the quotes around names that contain spaces. An empty reason or the placeholder fails the check. Keep retirement rows in the approval file. The received file carries them forward and keeps any old row that still needs a decision. Use a new stored name when you change the signature of a retired name. Follow the upgrade rules before retiring an entry. See [Entity versioning](entity-versioning.md) and [Step workflow versioning](step-workflows.md#change-a-stored-step).
