#### 0.2.0-beta.5 December 29th 2026 ####

- Built against Akka.NET 1.6.0-rc.2. NuGet sorts it above every 1.6.0 beta, `1.6.0-beta10` included, so an update to the latest prerelease offers it. Read the Akka.NET notes for [rc.1](https://github.com/akkadotnet/akka.net/releases/tag/1.6.0-rc.1) and [rc.2](https://github.com/akkadotnet/akka.net/releases/tag/1.6.0-rc.2) before you upgrade a cluster.
- Since rc.1, Akka.NET needs a serializer binding for every type that is sent to another node or stored. Akka.Durable already checks an entity's and a workflow's own types at host start. Bind the other messages that your application sends between nodes or persists.
- Since rc.1, a message whose type can contain itself can nest at most 100 levels deep. A state or an event with deeper nesting can no longer be written or read. Store it as a flat collection.
- `DurableEntityTestKit` with `VerifyMessageSerialization` on supports `WithJournalWrite`, `WithSnapshotSave` and the other fault injection methods on Akka.NET 1.6.0-rc.2. With serializer bindings now required, they would time out.
- The build and every pull request of the library now check its stored and wire formats against the last release. A change that would break stored data fails.
- A new checkout sample shows the same entity and workflow in [C#](samples/Checkout.CSharp/README.md) and [F#](samples/Checkout.FSharp/README.md).
- No stored format changes. This release writes the same bytes as 0.2.0-beta.4 for each of the library's own records.

#### 0.2.0-beta.4 December 23rd 2026 ####

- F# step handlers pass a union case to `Go`, `Stay` and `Finish`: `ctx.Go(ConfirmingPayment { Receipt = receipt })`. The record needs no type annotation when records share field names. The host reads the case to check which steps a rule can enter. See [Write a workflow in F#](docs/workflows-in-fsharp.md).
- `EntityDefinition.Ref(system, id)` returns a ref to one entity in a started host, like `StepWorkflow.Ref`. It carries headers like an injected `IDurableEntityRefs`. See [Reading state](docs/reading-state.md).
- `WorkflowEffect(start)` omits `answer:` when the entity's outcome type is the workflow's outcome type. See [Starting a workflow from an entity](docs/starting-a-workflow-from-an-entity.md).
- No stored format changes.

#### 0.2.0-beta.3 December 18th 2026 ####

- An effect handler takes the attempt's `EffectContext` as its first parameter: `(EffectContext context, YourService service, YourEffect effect) => ...`, or `(EffectContext context, YourEffect effect) => ...` with no service. `Durable.Token` and `Durable.Delivery` are removed: use `context.Token` and `context.Delivery`. See [Migrate to 0.2](docs/migrating-to-0.2.md#move-to-beta3).
- Built against Akka.NET 1.6.0-beta10. NuGet sorts `1.6.0-beta10` below `1.6.0-beta2` through `1.6.0-beta9`. Reference the Akka.NET packages you use at `1.6.0-beta10` explicitly: an update to "latest" does not offer it.
- Akka.NET 1.6.0-beta10 sets `akka.actor.ask-timeout` to 5 seconds; before, it had no limit. A token you pass to `Ask`, `GetStateAsync`, `GetPendingWorkAsync`, or to a workflow run ref's `Start`, `Signal` or `GetStatusAsync`, alone decides how long the call waits. Without a token, the ask timeout decides. See [Sending commands](docs/sending-commands.md).
- Work that asks another entity, or starts or signals a workflow, waits for `EntityOptions.WorkTimeout` and never for the ask timeout. Under the 5 second default, a receiver slower than 5 seconds would have failed the attempt early. Its last attempt would have given up with `RetriesExhausted` and not `OutcomeUnknown`, though the receiver could still act on it.
- No stored format changes.

#### 0.2.0-beta.2 December 14th 2026 ####

- An entity's work runs in order for each receiver: the effect type, the target entity of an ask, or the target workflow of a signal. Work for one receiver runs one item at a time, in the order it was issued, and a failed item keeps its place. Before, work ran in any order, and a retry could land after newer work. See [Work runs in order for each receiver](docs/work-and-continuations.md#work-runs-in-order-for-each-receiver).
- A workflow start has a receiver of its own, so a signal that waits for the start never holds it up. An effect that starts a workflow and waits for its outcome has that workflow as its receiver.
- The next work for a receiver waits until a timed-out attempt really ends.
- Work that waits its turn still gives up at its deadline.
- Step workflows are unchanged: the work of one step runs side by side.

#### 0.2.0-beta.1 December 12th 2026 ####

- Step workflows replace the durable await engine. See [Migrate to 0.2](docs/migrating-to-0.2.md#move-to-beta1).
- The F# package is removed. Use the core package and Akka.NET Serialization V2 for F#.
- `DecisionContext.DeliveryId` is removed. Carry an ID in the command if its handler needs to recognize a repeat.
- The `additionalAssemblies` parameters on `DurableSurface` are removed.
- The TestKit's `WorkflowRun` and `WorkflowHistory` APIs are removed. Use `StepScenario` for step decisions.
- Workflow `Until` and `Watch` use `StepWorkflowStatus<TStep, TOutcome>`.
- `Step(...)` places the new `wakeAt:` argument before `on:`. Use `wakeAt:` for an absolute wake time.
- The `Parked` run and signal statuses and the `AlreadyParked` start result are removed.
- An ignored signal stores its ID if it has one. A repeat returns `Duplicate`.
- `WorkGaveUp.Error` always has a value.
- Step status shows pending work and retries.
- `StepScenario.WhenGaveUp` runs an effect's give-up mapper.
- Step manifests can use any positive version in `-vN`.
- New one-off timers retry until acknowledged, cancelled or expired by the delivery window.

**Fixes**

- When several work items give up together, the entity decides them one at a time. Before, a step could be entered twice and issue its work twice.
- If the journal rejects the record of a new attempt, the next wake tries it again. Before, the retries stopped until the entity restarted.
- `NextWake` keeps the original due time after a refused wake and a restart.

#### 0.2.0-alpha.12 December 11th 2026 ####

**Fixes**

* `StepWorkflowRunRef.GetStatusAsync` works when a header propagator adds headers. The read was sent with the caller's headers, and the run refused it as a message that is not a start or a signal. A read now carries no headers, as on an entity ref.

#### 0.2.0-alpha.11 December 11th 2026 ####

**Breaking changes from 0.2.0-alpha.10**

* Akka.Durable requires Akka.NET 1.6.0-beta9.
* Serialization V2 writes generated payloads inline and omits empty manifests. The stored bytes change. Journals from earlier alphas are incompatible with this release. 0.2.0 is still undeployed, so there is no journal migration.

**Changes**

* Serialization V2 generates `CreateSerializerDetails`. Keep passing the factory to `WithCustomSerializer`.
* F# entities and step workflows use Serialization V2 through a C# bridge project.
* `FindRegisteredEffect(Type)` finds a registration when the effect type is known only at run time.

#### 0.2.0-alpha.10 December 11th 2026 ####

**Breaking changes from 0.2.0-alpha.9**

* Replace `Fail(request, reason)` with `Fail(reason)`. An outcome can fail the waiting ask without carrying the request.
* Replace the step run's `GetStatus` with `GetStatusAsync`.

**Additions**

* Use `WatchStatusAsync` to watch a step run and `WaitForStatusAsync` to wait for a match. The status includes the next wake and the finish time when available.
* Read `WorkGaveUp.Error` for the last live attempt's exception message.
* Use `FindRegisteredEffect<TEffect>()` to look up an effect registration on an entity or step workflow definition.
* The library checks its own stored manifests and fields against a checked-in approval file.

#### 0.2.0-alpha.9 December 11th 2026 ####

**Breaking changes from 0.2.0-alpha.8**

* **Reminder write order.** The engine stores a new reminder before it writes the decision. It cancels an old reminder after the write. A failed write can leave an extra reminder. Entity commands from those reminders use the current state.
* **Durable await is obsolete.** It keeps working in alpha.9 and is removed in 0.2.0-beta.1. Use step workflows for new runs.
* **Askable command marker.** Keep `IReplies<TCommand, TReply>` on the case and remove `ToCommand`. The host checks how the case becomes a command at startup.
* **Effect registration.** Pass handlers through the definition constructor's `effects:` argument. The definition no longer has `Effect` or `WorkflowEffect` methods.
* **Decision return type.** Every factory on `ctx` returns `Decision<TCommand, TEvent>`.
* **F# decision helpers.** Remove `handled`, `ignored`, `stash` and `unhandled`. Return the decision from `ctx` directly.

* **TestKit packages.** Keep `Aaron.Akka.Durable.TestKit` for decision tests and stored work checks with any test framework. Use `Aaron.Akka.Durable.TestKit.Xunit` for hosted fixtures and SQLite journal tests. Both packages use the `Akka.Durable.TestKit` namespace. TestKit assertions now throw `DurableTestException`.
* **Effect guards.** Use `guard:` to pass a guard to an effect registration in C# or F#.
* **Work observations.** Observers receive `RetryScheduled` between attempts. It carries the time when the next attempt becomes eligible. Use `work.Stage.IsSettled()` to identify terminal stages.

* **Step workflows.** Define steps as records. Moves, entry work and finishes run on the entity engine. Use `WithStepWorkflow` to host a definition and `StepScenario` to test it. One `Step<TCase>` method takes `enter:` for one item or `enterAll:` for a list. F# can infer the handler parameter from the step type.
* **Signal acknowledgements.** Pass both `delivered:` and `notDelivered:` to handle a signal acknowledgement. The entity gets `delivered:` for accepted, duplicate and parked signals. It gets `notDelivered:` for a closed run or an acknowledged missing run. Signal work uses the `durable-stored-signal-v4` manifest.
* **Step workflow tests.** Use `.Start(workflow, id, initialStep)` to check a start from an entity. `AdvanceClockTo` sets the time used by the first wait even when called before the run starts.
* **Fail the asker.** Use `Fail(request, reason)` to fail a waiting `Ask` from a decision or outcome. Use `ThenFailed` to check the reason in a scenario.
* **Inspect registered effects.** Read `RegisteredEffects` for manifests, retry settings, guards, give-up mappers and deadlines.
* **Find missing services at startup.** The startup error lists all missing effect services by entity. Pass a service provider to `DeciderScenario.For` for the same check.
* **Approve stored work changes.** Surface failures print retirement lines for removed rows. The scan reports skipped assembly members when they could hide a stored name.

#### 0.2.0-alpha.8 December 9th 2026 ####

**Breaking changes from 0.2.0-alpha.7**

* **Entity effects are records.** Issue a record with `Work.Issue` and register its handler once with `Effect` on the entity definition. Register a serializer for each effect record. The new entity work format uses `-v3` manifests. Use clean entity storage when upgrading.
* **Give effects their own outcomes.** Pass the name, initial state, `Decide`, `OnOutcome` and `Evolve` in that order. Both mappers return the entity's outcome type. An `answer:` mapper for a `Task` handler takes only the effect.
* **Retry settings live on the registration.** A deploy can change the retry policy, guard and deadline for pending effects. A bounded policy, guard or deadline requires a give-up mapper at compile time. The three-type entity definition supports unbounded acknowledgement-only effects.
* **Entity method names leave the journal.** Effect types replace method pins and continuations in entity work. `DurableSurface` lists entity effects and their outcome protocols and keeps its workflow rows. Durable-await workflows keep their existing replay keys and pins.

* **Decision failures reach callers.** A waiting `Ask` fails when `Decide`, an outcome mapper or `OnOutcome` throws. The actor keeps a completed effect's result in memory and retries the decision with backoff. It writes nothing for a failed decision and uses no service attempts for these retries.
* **`OutcomeUnknown` give-up reason.** When the last allowed attempt times out, or a restart cuts it off, `gaveUp` receives `WorkGiveUpReason.OutcomeUnknown` and not `RetriesExhausted`. The service may have done the work, so check with it before you treat the effect as failed.
* **Effect registration checks.** The host checks effect services at startup. Hosting and TestKit share a scan for missing handlers. An effect needs an explicit manifest by default. Pass `requireExplicitNames: false` to allow CLR-derived names.
* **Local reminders.** `WithDurableEntityReminders` configures Akka.Reminders with the resolver for local durable entities.
* **F# entities.** `Aaron.Akka.Durable.FSharp` adds the `handled`, `ignored`, `stash` and `unhandled` decision helpers. Use discriminated unions and plain lambdas for entity protocols and effects. Configure an Akka serializer for your entity payloads.
* **Testing and docs.** TestKit works with xUnit v3 projects. `Given` creates a new scenario. `ThenNoWork` checks that a decision issues no work. `ThenEffects` excludes replies. Assertion messages show expected and actual values, including F# records and unions. All three packages ship XML documentation. The guide starts with a compiled shipment entity and its tests.

#### 0.2.0-alpha.7 December 7th 2026 ####

**Breaking changes from 0.2.0-alpha.6**

* **Stored name attributes.** Replace `[DurableOperation]` and `[DurableContinuation]` with `[Durable("name")]`. Keep each name and signature so stored entity work still resolves. The attribute is optional. Methods without it keep their CLR names. Duplicate pins fail at host start, including on hosts that register only workflows.
* **Parked run results.** Add `AlreadyParked` to exhaustive switches on `StartResult<TOutcome>`. `Start` returns this case for an existing parked run. `Signal` returns `WorkflowSignalStatus.Parked` after saving the signal. It keeps one inbox entry per signal ID. The run can consume the signal after release.
* **Pinned workflow call keys.** A pinned call uses the stored name and signature as its identity. Alpha.6 keys also carried the CLR service. Most of those keys replay as written. If an old pin starts with its service's full CLR name followed by a dot, finish those runs before upgrading or use a read event adapter to clear the CLR service from the stored key.

**Entity hosting and upgrade checks**

* **SQL journals.** Entities and workflows hold commands during async reminder operations without sending empty journal writes. Repeated empty writes could open the SQL journal's shared circuit breaker. TestKit guards against empty batches.
* **Entity recovery.** A failed recovery logs an error and retries with exponential backoff from one second up to 30 seconds. Local and sharded hosting keep the same backoff when commands and reminders arrive. The error names unresolved stored work and points to ways to repair it.
* **Entity metrics.** The `Akka.Durable` meter reports entities waiting to retry recovery, recovery failures, work give-ups and failed attempts. See [Observing what entities do](docs/observing-what-entities-do.md).
* **Recovery health check.** Register `AddDurableEntityRecoveryHealthCheck()` to report entities on the node that are waiting to retry recovery. The check includes each entity's type, id and error. Use it to gate a deploy after reminders have had time to activate pending work. See [Observing what entities do](docs/observing-what-entities-do.md).
* **Surface approvals.** `DurableSurface` reads compiled C# and F# call sites and checks stored names and signatures. It can require explicit names. Give it the previous approved file in CI to catch deleted entries. Deliberate breaks keep a retirement row with a reason. A retired name is reserved against signature changes. See [Check for stored work breaks](docs/version-break-checks.md).
* **Workflow history checks.** `WorkflowHistory` records a run in a hosted test and replays its history without a host. Replay ignores local variable renames and formatting changes. The journal keeps expression text for diagnostics. Give a changed path a new workflow type name while old runs are still active.

#### 0.2.0-alpha.6 December 6th 2026 ####

* **Wait again on a call.** A signal or deadline leaves the call running. Wait again on the same handle to get its answer. The answer keeps the call's step and each signal or deadline that wins gets its own step. C# and F# support the same waits.
* **Stop retries explicitly.** Await `handle.Stop()` to remove the call's wake and record the stop. A wait on a stopped handle fails with the call's step number. Returning from `Run` stops unanswered handles that the workflow waited on. A refused removal fails the operation. An unused handle still fails completion.

**What you change from 0.2.0-alpha.5.** Add `await handle.Stop()` to signal or deadline branches that abandon a call. Wait again on the same handle when the call should finish. Keep existing plain calls and their expressions. Upgrade every workflow host before writing the new handle waits and stops. Alpha.6 parks on the retired `CallSignal` and `CallDeadline` answers. These answers never reached production.

#### 0.2.0-alpha.5 December 6th 2026 ####

* **Race a call.** Use `ctx.Start` and `ctx.Wait` to race a service call against a workflow signal and an optional deadline. The call keeps one step. A losing call stops retrying. C# and F# both support the race.
* **Release a parked run.** An operator can accept the new key for a specific run and step. A read adapter can make the same key change across runs.
* **Read newer journals.** A reader parks when it finds an unknown step or answer kind and reports the step.

**What you change from 0.2.0-alpha.4.** Keep existing plain calls. Where a workflow needs a signal during a retry, keep the call expression and put it in `ctx.Start`. Wait on its handle and handle each result. Upgrade the workflow hosts before writing race winners or key approvals.

#### 0.2.0-alpha.4 December 6th 2026 ####

* **Fix: workflow reminders.** A settled step removes its wake from Akka.Reminders. A child removes its outcome delivery wake after the parent acknowledges the outcome. If removal fails, a late wake leaves the settled step alone.
* **Fix: waiting before a workflow starts.** `WaitForOutcome` waits through `NotStarted` until the run finishes, parks or the caller cancels.

#### 0.2.0-alpha.3 December 5th 2026 ####

**Durable await workflows.** Write a process as an `async Durable<TOutcome>` method. The journal keeps each step's answer and identity. A replay uses those answers and parks at the first incompatible step.

* **Calls, signals and deadlines.** Use `ctx.Call` for service I/O, a typed entity `Ask` for commands, and `Wait` for signals and deadlines. Signals have a durable inbox. Deadlines use Akka.Reminders.
* **F# workflows.** Use `durable { }` in `FSharpWorkflow` with native F# signals and outcomes. `WithFSharpWorkflow` binds the protocol types. The builder rejects foreign awaits at compile time.
* **Child workflows.** Start children at deterministic IDs. Wait for a child's outcome or join several children. An entity can also attach an outcome continuation when it starts a workflow.
* **Run inspection.** Read the current step, pending call, next wake and committed answers by run ID. An Akka.Persistence read adapter can update a stored step.

**What you change from 0.2.0-alpha.2.** To move a workflow, use a `Workflow<TInput, TSignal, TOutcome>` class and a typed address. Move cancellation into the signal union. Drain alpha.2 runs before cutover and start new runs with clean workflow storage. This release removes `WorkflowDefinition`, the old refs, workflow effect handlers and the `durable-wf-*` serializers. Keep the default input version on the old path when you later change a durable-await workflow.

* **Streams in core.** Remove the `Aaron.Akka.Durable.Streams` package reference when upgrading from 0.2.0-alpha.2. The core package includes the same Streams API in the `Akka.Durable.Streams` namespace. Workflow stages use the durable run refs. `Notify` takes a stable signal ID and reports inbox delivery. `Until` and `Watch` observe run status.
* **Recovery checks.** Process-kill tests recover the SQLite journal. A two-node test moves a sharded run during its wait.

* **Enum values.** Standalone enum arguments and `with:` values use the framework serializer. Recovery fails with the type and value when a stored number is no longer valid for the enum.
* **Work inspection.** `StoredCall.BusinessArguments` shows the business values in order. `StoredCall.Arguments` exposes every slot, including the delivery and cancellation placeholders.

#### 0.2.0-alpha.2 December 5th 2026 ####

**Entity work follow-ups from the first application port.** Calls carry common scalar values directly. Pinned methods can move. Pure decision tests can read work and drive its continuations with the core package.

* **Call values.** Common scalar arguments and `with:` values use the framework serializer. Bind custom values in an application serializer. A missing binding refuses the decision before the write.
* **Method pins.** The host checks for duplicate pins at startup. The pin resolves a stored method by name, and the runtime checks the signature before dispatch.
* **Give-up and deadlines.** A bounded continuation can take a `WorkGiveUpReason`. A try exactly at `notAfter` is allowed.
* **Short decisions.** Start with `ctx.Then`, `ctx.Schedule` or `ctx.Reply` when the decision has no events to write.
* **Pure tests.** Use `WorkItems`, `Inspect`, `Answer` and `GiveUp` from the core package. The TestKit uses the same API.
* **Fix: retry wake failures.** The entity reports a refused retry reminder and passivates. The earlier stored wake can then bring the entity back and resume the work.

**What you change from 0.2.0-alpha.1.** Remove any extra tick added to a call deadline. Give operation and continuation pins distinct names. For trimmed builds, use `WithDurableMethodContainer(typeof(YourType))` to preserve methods that cold recovery needs and your build would otherwise remove. Reset alpha.1 data that contains stored work before running alpha.2. Alpha.2 uses new stored-work manifests.

See [Migrate to 0.2](docs/migrating-to-0.2.md) for changes from 0.1.0-alpha.11.

#### 0.2.0-alpha.1 December 5th 2026 ####

**Typed work and continuations for entities.** A decision can record a call with its events. The result reaches a named static continuation with the current state and the context carried by the request.

* **`Call`, `Ask`, `Signal` and `Start`.** Attach work with `Then`. The runtime delivers it after the write. Calls resolve services from a fresh DI scope for each attempt.
* **Retry and delivery controls.** Use `Retry.Once` or `Retry.Backoff` with a give-up continuation. Use `Retry.UntilAcknowledged` for work that can repeat until it succeeds. A continuation can request another attempt with `ctx.RetryLater()`.
* **Pending work and observations.** Read the operation and continuation names with `GetPendingWorkAsync()`. The observer reports attempts, outcomes and stuck work.
* **Stored work and tests.** Read event adapters can update public records such as `StoredCall`. The TestKit can assert work, drive its continuations and copy a SQLite journal between an old writer and a new reader.

**What you change from 0.1.0-alpha.11.** Use `EntityOptions.WorkTimeout` for the time limit of an attempt. Use `InitialState` for the initializer on `WorkflowDefinition`; `Start(id, input)` builds entity work.

* Entity decision builders remove `Execute`, `Run`, `Send`, `Tell` and calls declared with `.Uses`. Use `Then` with typed work. Use a named give-up continuation on each bounded work request in place of `GaveUp` on the entity definition.
* Register entity call targets as ordinary DI services. `WorkDelivery` gives a service its work ID and attempt number. The workflow engine still uses `IEffectHandler<TEffect, TOutcome>` and `EffectDelivery`. Register those handlers with `AddWorkflowEffectHandler`.
* Observers use `WorkMoved`, `WorkObserved` and `CauseKind.WorkAnswer`. The journal and snapshot serializers no longer read the 0.1 entity effect records.

#### 0.1.0-alpha.11 November 19th 2026 ####

**Headers beside a command.** A few opaque strings travel beside a command, so an application can say which request a chain of work belongs to without putting that into its command and event types. Akka.Durable is still a proof of concept, not an official Akka.NET project.

* **`IHeaderPropagator`.** `Inject` adds headers at every send. The library carries them, stores them with each recorded effect, and calls `Restore` before an effect handler runs, also for a retry and after a restart. `InjectForTimer` lets an application mark a chain that one of an entity's own timers started. Register one with `AddDurableHeaderPropagator<T>()`. `Decide`, `Evolve` and effect handlers never see headers.
* **`Headers` on the observations.** `EventSaved`, `EffectObserved` and `TimerObserved` have a new `Headers` member.
* **Fix: a timer whose command `Decide` stashed was reported as `Fired` twice.** It is now reported once, when its command is decided.
* **New guide page,** "Headers beside a command".

**What you change from 0.1.0-alpha.10:** three things.

1. Code that constructs `EventSaved`, `EffectObserved` or `TimerObserved` itself (tests, usually) passes the new `Headers` member. Observers that only read them need no change.
2. Roll out in two steps if you use headers in a cluster. First run this version on every node. Only then register a propagator, because a node on an older version cannot read a command that carries headers.
3. Nothing to migrate in storage. Each recorded effect gains one new field. Records written before it still read, and an older version skips the field.

#### 0.1.0-alpha.10 November 19th 2026 ####

**A read-only observer for what entities do.** `IDurableObserver` sees what entities and workflows do. Akka.Durable is still a proof of concept, not an official Akka.NET project.

* **`IDurableObserver`** sees each saved event, with the command that decided it and what started the decision: a command, a timer, the answer of a recorded effect, or the library's work after recovery. It sees each stage of a recorded effect: issued, attempt started, acknowledged and gave up. It sees each timer that is set, cancelled or fired. Register an observer with `AddDurableObserver<T>()`.
* **`AddDurableEventStreamPublisher()`** publishes the same observations to the actor system's event stream. Subscribe to `IDurableObservation`.
* **The observer is read-only.** It is called after the journal write. It is never called while an entity recovers. An observer that throws is logged, and it cannot affect the entity.
* **A new guide page,** "Observing what entities do", has a telemetry example and an audit trail example.

**What you change from 0.1.0-alpha.9:** nothing. Nothing on the wire or in storage changes, so no migration is needed.

#### 0.1.0-alpha.9 November 18th 2026 ####

**Akka.NET 1.6.0-beta8 and the official `Akka.Reminders` package.** Akka.Durable now depends on `Akka.Reminders`, which ships with Akka.NET from 1.6.0-beta8 on, in place of `Aaron.Akka.Reminders`. No API of Akka.Durable changes. Akka.Durable is still a proof of concept, not an official Akka.NET project.

* **The Akka.NET packages are 1.6.0-beta8.**
* **`Akka.Reminders` replaces `Aaron.Akka.Reminders`.** Only the package id is different. The assembly name and the namespaces are the same, so no `using` line changes.
* **Akka.Durable does not use the new retry setting of a reminder** (`ReminderRetryPolicy.UntilAcknowledged`, new in Akka.Reminders 1.6.0-beta8). Its reminders are delivered as before.

**What you change from 0.1.0-alpha.8:** three steps.

1. Replace each `Aaron.Akka.Reminders` package with the `Akka.Reminders` package of the same kind, at 1.6.0-beta8. For example, `Aaron.Akka.Reminders.SqlServer` becomes `Akka.Reminders.SqlServer`. Do not keep both: the two families ship an assembly with the same name.
2. Move your other Akka.NET packages to 1.6.0-beta8.
3. Let the reminder store update its schema. Akka.Reminders 1.6.0-beta8 adds one column to the reminder table, for the retry setting. Reminders that are already stored are kept. When the store creates its own schema at start, it adds the column. When your application's database login cannot change the schema, add the column before you deploy. The Akka.NET 1.6.0-beta8 release notes have the details.

Nothing that Akka.Durable stores changes.

#### 0.1.0-alpha.8 November 13th 2026 ####

**Fix: an entity host is no longer refused at start because of another entity's effect.** This fault was new in 0.1.0-alpha.7. Akka.Durable is still a proof of concept, not an official Akka.NET project.

* **The fault.** At host start, each entity type checked every effect handler with no answer, in the whole container. A host that runs one entity type was refused when the container also held a no-answer handler for an effect of another entity type, and the host did not register that other type's serializer. The error named the entity type that was starting, not the one that issues the effect. A test host that runs one entity with a shared set of handlers hit this.
* **At start, an entity type now checks only the effects whose handler answers with its own command type.** Their owner is certain.
* **An effect whose handler has no answer, and that has no serializer of its own,** is refused at the issuing entity's first `Execute` of it, before anything is written. The error names that entity type, the effect and the line to add. A missing `GaveUp` is refused in the same place. This check applies to entities hosted with `WithDurableEntity`.

**What you change from 0.1.0-alpha.7:** nothing. Nothing stored changes.

#### 0.1.0-alpha.7 November 13th 2026 ####

**Breaking change: `IEffect<TCommand>` is removed.** An effect that an entity issues with `Execute` is now a plain record. The command for a give-up comes from one function on the entity's definition, as it does for a workflow. Akka.Durable is still a proof of concept, not an official Akka.NET project.

* **Removed: `IEffect<TCommand>`** and its `GaveUp` method. `Execute` takes any record.
* **Added: `GaveUp` on `EntityDefinition`.** It is an optional, named argument: `new(name, initialState, Decide, Evolve, GaveUp: g => new YourCommand(g.Reason))`. It is one function for all the effects of the entity. `WorkGaveUp.Work` is the effect that got no answer, so the function, or `Decide`, can tell the effects apart. A workflow's definition has a `GaveUp` with the same name and shape.
* **A missing `GaveUp` fails early.** The host does not start when an entity type has an effect handler that answers with its command type and no `GaveUp`. The error names the entity type and the argument to add. When every handler of the entity has no answer, the host cannot see which entity issues the effect. The first `Execute` is then refused before anything is written, with the same message, and the entity restarts.
* **A handler that answers with another command type** is refused at the first `Execute`, before anything is written. Before, the host refused to start. The host can no longer tell this handler from the handler of another entity.
* **The start-up checks no longer need the interface.** An entity host checks the serializer of every effect type whose handler answers with the entity's command type or has no answer. The check for Akka.Reminders uses the same handlers.
* **TestKit.** `WhenGaveUp` decides the command that the definition's `GaveUp` returns. `When` fails the test when a decision issues an effect and the definition has no `GaveUp`.

**What you change from 0.1.0-alpha.6:** two steps.

1. Remove `IEffect<TCommand>` and the `GaveUp` method from each effect record.
2. Add `GaveUp:` to the entity's definition. For an entity with more than one effect, the function is a `switch` on `g.Work`, with the body of each old method in one arm.

```csharp
// Before
public sealed record VerifyRecipient(string Recipient) : IInvoiceProtocol, IEffect<InvoiceCommand>
{ public InvoiceCommand GaveUp(WorkGaveUp g) => new RecipientRejected($"directory: {g.Reason}"); }
// After
public sealed record VerifyRecipient(string Recipient) : IInvoiceProtocol;
new(new EntityTypeName("invoices"), _ => new Draft(), Decide, Evolve, GaveUp: g => new RecipientRejected($"directory: {g.Reason}"));
```

Nothing stored changes. An effect is stored through its own serializer and manifest, and the interface was never part of that. An effect that was journaled before the upgrade gives up through the new `GaveUp`.

#### 0.1.0-alpha.6 November 12th 2026 ####

Sixth alpha release of Akka.Durable. A caller can now wait for an entity's or a workflow's state, and watch it, without polling. `WaitForOutcome` is built on this and no longer polls. Akka.Durable is still a proof of concept, not an official Akka.NET project.

* **`WaitForStateAsync(until, cancellationToken)`** on `IDurableEntityRef` and `IWorkflowRef`. It returns the first snapshot whose state satisfies `until`. The token is required: it is the time limit, and when it fires the wait throws `OperationCanceledException`. When the state already satisfies `until`, it returns after one round trip. The predicate runs in the caller's process; the entity never sees it.
* **`WatchStateAsync(cancellationToken)`** on the same refs. An `IAsyncEnumerable` of snapshots: the current state first, then one after each later write that holds events. A slow reader gets the newest snapshot it has not read. For a workflow, the stream ends after the finished snapshot.
* **The guarantee.** On subscribing you get the current state, and then one snapshot after each later write that holds events, in order, each with the sequence number `GetStateAsync` would return at that moment. A snapshot is sent only after its events are journaled and its `Run` effects have finished. When the entity stops, passivates, restarts or moves, the subscription registers again by itself and goes on from the state the entity has then, so states in that time can be missed. This is a live, best-effort push held in memory, not durable delivery: nothing is journaled or sent again, and a reaction that must happen belongs in an effect.
* **`WaitForOutcome(cancellationToken)`** no longer polls. It waits on the subscription. `pollEvery` is removed, and the token is required.
* **Removed: `CommittedEvent<TEvent>` and `EntityUpdate<TState, TEvent>`.** Nothing used them. The event type stays on `IDurableEntityRef`.

**What you change from 0.1.0-alpha.5:** `WaitForOutcome(pollEvery, token)` becomes `WaitForOutcome(token)`, and a call without a token now needs one. Remove any use of `CommittedEvent<TEvent>` or `EntityUpdate<TState, TEvent>`. A loop that reads `GetStateAsync` until the state changes can become one `WaitForStateAsync`. Nothing stored changes: a subscription writes nothing to the journal, the snapshot store or the reminder store. During a rolling upgrade, a subscription to an entity on a node that still runs 0.1.0-alpha.5 does not connect until that node is upgraded, so a wait runs to its token. Upgrade every node before you rely on a subscription.

Not yet implemented: delivery of a workflow's outcome to the entity or workflow that started it, child workflows, a scenario test kit for workflows, event subscriptions, entity contracts and proxies, source generation, and snapshot retention tests.

#### 0.1.0-alpha.5 November 11th 2026 ####

Fifth alpha release of Akka.Durable. A workflow's work can now be retried by a policy, as an entity's effects are, and `Again` can wait before it repeats the work. Akka.Durable is still a proof of concept, not an official Akka.NET project.

* **Retry policies on workflow work.** Register the handler with a policy, for example `AddEffectHandler<ChargeCard, CheckoutFact, ChargeCardHandler>(Retry.Backoff(first, max, attempts))`. These are the same `Retry.Every`, `Retry.Backoff` and `Retry.UntilAcknowledged` as for entities, written once for each effect type. `ctx.Execute` takes no policy. A handler registered with a policy must be safe to repeat.
* **What a policy does.** A failed or timed-out attempt is attempted again after the policy's wait. Each attempt after the first is journaled before it runs, and the wait is a date in the workflow's reminder, so a restart keeps both, and a passivated workflow is woken. After a restart, an attempt that had no answer is attempted again. Between two attempts nothing is in flight, so facts from outside, cancels and timers are decided at once. A move to another state ends the retries, and a late answer of an earlier attempt is dropped.
* **`RetriesExhausted` for workflows.** When a limited policy runs out, the definition's `GaveUp` receives `GaveUpReason.RetriesExhausted`, with the number of attempts in `WorkGaveUp.Attempts` and the last failure in `Error`. `Retry.UntilAcknowledged` never gives up.
* **The idempotency key.** `EffectDelivery.Id` is the same on every attempt of one piece of work, and `Attempt` counts them. Give `delivery.Id.Value` to the other system as the idempotency key.
* **`ctx.Again(after)`.** Keeps the state and issues its work again after the delay. The delay survives a restart and wakes a passivated workflow. It shares the workflow's one reminder with the state's timers and the pending retries, and it does not move the timers. `ctx.Again()` is unchanged.
* **Held facts are decided before a finish.** A fact or a cancel that arrives while work is in flight is held, and the sender gets `Held`. When the work's answer leads to `Finish`, `Decide` now gets the held facts first, in the order they arrived, in the same state. A held fact that moves the workflow on wins, and the first finish does not happen. Otherwise the workflow finishes with the answer's outcome. Before, the held facts were dropped without a log entry. A workflow that holds no fact at its finish behaves as before.
* **A late answer of earlier work is dropped.** An answer to work of a state the workflow has left, or of an entry that `Again` replaced, is no longer decided or held as a fact from outside. It is logged at debug level. This was already the rule for work with a retry policy. A fact type that several pieces of work share can no longer be taken as the answer to the current work.
* **`IDurableJournalRecord`.** Every record that the library writes to a journal implements this public marker: the records of an entity's `Execute`, a workflow's events, and the snapshot envelope. A projection skips them with one type test.

**What you change from 0.1.0-alpha.4:** little. Work whose handler has no policy behaves as before: one attempt, then the give-up fact. A `Decide` that relied on a late answer of earlier work arriving as a fact no longer gets it: send that fact from outside with `Notify`, or keep the work in the state until it answers. A workflow that added a rest state before it finishes, only so that held facts would be decided, can remove that state. A projection that reads the journal can replace its own list of the library's record types with a test for `IDurableJournalRecord`. A journal written by this release cannot be read by 0.1.0-alpha.4 once a workflow has retried work, used `Again(after)`, or finished after held facts.

Not yet implemented: delivery of a workflow's outcome to the entity or workflow that started it, child workflows, a scenario test kit for workflows, state and event subscriptions, entity contracts and proxies, source generation, and snapshot retention tests.

#### 0.1.0-alpha.4 November 11th 2026 ####

Fourth alpha release of Akka.Durable. An entity's `Execute` is now recorded with its decision, and a retry policy makes the library redeliver it, which gives entities a built-in outbox. An entity can also start, notify and cancel a workflow from a decision. This release changes parts of the 0.1.0-alpha.3 API. Akka.Durable is still a proof of concept, not an official Akka.NET project.

* **Every `Execute` is recorded.** The effect is journaled in the same atomic write as the events of the decision that issued it. It is attempted once, and `Decide` always gets its answer or a give-up: `Failed`, `TimedOut`, or `Interrupted` after a crash. A handler that throws is no longer logged and dropped.
* **A built-in outbox.** Register a handler with a retry policy, for example `AddEffectHandler<TEffect, THandler>(Retry.UntilAcknowledged(first, max))`, and the library redelivers the effect until the handler acknowledges it, after a crash, a passivation or a shard move too. `Retry.Every` and `Retry.Backoff` stop after a number of attempts and give up with `RetriesExhausted`. Delivery is at least once, so a handler that is registered with a policy must be safe to repeat.
* **`AddEffectHandler` registers a handler and its route.** A recovered effect finds its handler through the route. An entity effect whose handler has no route is refused at its first `Execute`. Two handlers for one effect type fail at startup.
* **`IEffect<TCommand>`.** An entity effect type implements it to turn a give-up into one of the entity's commands, and `Execute` requires it. Entity effect types are journaled, so they need a serializer; the host checks this at startup.
* **`EffectDelivery`.** Every handler receives a stable effect id and the attempt number, so its work can be made safe to repeat. `IEffectHandler<TEffect>` is the form with no answer for `Decide`.
* **An entity starts, notifies and cancels a workflow.** Declare the workflow with `Uses(definition)` on the entity definition, then call `Start`, `Notify` or `Cancel` on a decision. A start is recorded and delivered until the workflow answers. `Notify` and `Cancel` are recorded and attempted once; their answer and their give-up become commands through `Uses(definition, told:, gaveUp:)`. A workflow that is not hosted fails the host at startup.
* **`Resume` is removed.** A recorded effect comes back by itself. "Ask again after a crash" is an arm in `Decide` on the `Interrupted` give-up.
* **Akka.Reminders is required** for an entity that has effect handlers or uses a workflow; the host refuses to start without it. Timer keys that start with `durable-` are reserved for the library.
* **A finished workflow cancels its wake reminder.**
* **`VerifyMessageSerialization` works with C# union events** on Akka.NET 1.6.0-beta7. It stays off by default.
* **TestKit.** `DeciderScenario` adds `WhenGaveUp`, `ThenStarted`, `ThenNotified` and `ThenCancelled`, and loses `Resumed()`. `DurableEntityTestKit` adds `PendingEffects`.
* **`Run`, `Tell` and `Send` are unchanged.** They are light and not recorded. If delivery must be guaranteed, write an effect handler and use `Execute`.
* **The repository builds with the stable .NET 11 SDK.**

Not yet implemented: retry policies on workflow work, `Again` with a delay, delivery of a workflow's outcome to the entity or workflow that started it, child workflows, a scenario test kit for workflows, state and event subscriptions, entity contracts and proxies, source generation, and snapshot retention tests.

Known issues: an entity that fails right after recovery is restarted with no delay, so a failure that repeats on every recovery restarts it in a loop. A reader of the journal now sees the library's own records between an entity's events, and `StateSnapshot.SequenceNr` counts them. A snapshot written by this release cannot be read by 0.1.0-alpha.3.

#### 0.1.0-alpha.3 November 10th 2026 ####

Third alpha release of Akka.Durable. It makes a workflow read typed, moves to Akka.NET 1.6.0-beta7, refuses an effect time limit that is not positive, and logs a missing effect handler as an error. Akka.Durable is still a proof of concept, not an official Akka.NET project.

* **A workflow is read the way an entity is read.** `GetStateAsync()` on a workflow ref returns `StateSnapshot<WorkflowStatus<TState, TOutcome>>`. The status is `WorkflowNotStarted`, `WorkflowRunning<TState>` with the state as you typed it, or `WorkflowFinished<TOutcome>` with the outcome. For a state type that is a union, a `switch` expression over `WorkflowRunning<TState>.State` needs no catch-all arm. `StateName` gives the name of the state for logs. `Status()` is removed.
* **Workflow refs have four type arguments.** They are now `IWorkflowRef<TInput, TState, TFact, TOutcome>` and `IWorkflowRefs<TInput, TState, TFact, TOutcome>`, in the same order as `WorkflowDefinition`. A workflow type is found by all four types, and `Get` throws `InvalidOperationException` when no hosted workflow type has them. The `WorkflowRef` helper in `DurableEntityTestKit` takes the same four.
* **`SequenceNr` on a workflow read.** It is the sequence number of the hosting entity's journal. Compare it with an earlier read to see whether anything changed. It is not a count of state changes: a fact that keeps the state also adds one.
* **An effect time limit of zero or less is refused.** `WithDurableEntity` and `WithDurableWorkflow` throw `ArgumentOutOfRangeException` when `EntityOptions.EffectTimeout` is zero or negative. `Timeout.InfiniteTimeSpan` is negative, so it is refused too. The message names the entity or workflow type and the value.
* **A missing effect handler is an error in the log.** When an entity or a workflow issues an effect with `Execute` and no `IEffectHandler` is registered for it, the library logs an error. The entry names the effect type, the handler interface to register, and the entity or workflow type and ID. It does not contain the effect's contents. A workflow still receives the give-up fact with the reason `Failed`, and `WorkGaveUp.Error` names the interface. An entity still fails and restarts, as before.
* **Akka.NET 1.6.0-beta7.** It contains the fix for the command-order issue listed for 0.1.0-alpha.2 (akkadotnet/akka.net#8942).

Not yet implemented: workflow retry policies, `Again` with a delay, child workflows, a scenario test kit for workflows, state and event subscriptions, entity contracts and proxies, source generation, and snapshot retention tests. `VerifyMessageSerialization` stays off by default in the TestKit (see akkadotnet/akka.net#8910).

Known issue: an entity that fails right after recovery is restarted with no delay, so a failure that repeats on every recovery restarts it in a loop.

#### 0.1.0-alpha.2 November 10th 2026 ####

Second alpha release of Akka.Durable. It adds durable workflows and effects whose result the entity decides on, and it changes parts of the 0.1.0-alpha.1 API. Akka.Durable is still a proof of concept, not an official Akka.NET project.

* **Durable workflows.** A workflow is a finite process that survives restarts. It starts once, moves through states that you define, and ends once with an outcome. A `WorkflowDefinition` holds five functions: `Start`, `Work`, `Decide`, `Cancel` and `GaveUp`.
* **Work is issued once.** When a workflow enters a state, the library issues that state's work one time and does not issue it again on its own. Work that fails, times out or is interrupted by a restart gives the workflow the fact that `GaveUp` returns, and `Decide` chooses what happens next.
* **Workflow hosting and refs.** `WithDurableWorkflow` hosts a workflow type, locally or in a shard region. `IWorkflowRefs<TInput, TFact, TOutcome>` hands out refs with `Start`, `Status`, `WaitForOutcome`, `Notify` and `Cancel`.
* **Facts from outside.** `Notify(fact)` sends a fact to a workflow, and `Cancel(reason, by)` asks it to stop. `Accepts<TMessage>` on the definition turns a message of another type into a fact. A fact that arrives while work is in flight is journaled and held, then decided when that work settles.
* **Workflow timers.** `ctx.Timer` in `Work` delivers a fact after a duration or at a date, and `ctx.All` gives one state several pieces of work and timers. Each workflow has one durable reminder, stored through Akka.Reminders, so a workflow type needs Akka.Reminders configured.
* **Commands from a workflow to an entity.** `ctx.Send` in `Work` sends a command to a durable entity, and the reply becomes one of the workflow's facts. The command is sent once. A send that gets no reply gives the workflow the give-up fact.
* **Effects with outcomes.** `Execute(effect)` issues a plain effect record, and the `IEffectHandler<TEffect, TCommand>` registered for it in DI runs it. The handler returns one of the entity's commands, which goes through `Decide`. The entity handles other commands while the handler runs, and a handler that throws or times out is logged and no command arrives.
* **`Run` is best effort.** `Run` no longer takes `onSuccess` or `onFailure`, and no result returns to the entity. A failure or timeout is logged and the decision continues. Use `Execute` when the entity needs the result.
* **`Resume` after a restart.** `EntityDefinition.Resume` lists the effects that are still pending for a recovered state. It runs once after recovery, before the first command, and it may not return events.
* **Entity to entity.** `Send<TOther>(id, command)` sends a command to another durable entity, and `Accepts<TMessage>` on the entity definition turns the reply into one of the sender's commands. `Send` replaces `Tell` to an entity ref from a decision, because `IEntityRef` no longer implements `ICanTell`.
* **Typed replies.** A command declares its reply type with `IReplies<TCommand, TReply>`. `Ask` infers the reply type from the command, and `Reply(request, reply)` takes the command that declared the reply. A command without the interface can be sent with `Tell` only.
* **`DecisionContext` has three type arguments.** It is now `DecisionContext<TState, TCommand, TEvent>`. `Decide` still receives the state as a parameter.
* **A stop waits for `Execute` work.** An entity that is asked to stop while an `Execute` handler is running finishes that work and decides its outcome before it stops. This applies to idle passivation in local and sharded hosting.
* **`ShardedHosting` replaces `ShardOptions`.** `WithDurableEntity` and `WithDurableWorkflow` take a `ShardedHosting` record with `Role`, `StateStoreMode`, `RememberEntities` and `RememberEntitiesStore`. Akka.Durable sets the stop message and idle passivation itself. Use `EntityOptions.PassivateIdleAfter` for the idle timeout.
* **One command type per entity type.** `WithDurableEntity` rejects a second entity type that uses a command type another entity type already uses. The error names both entity types and the command type.
* **Refused messages are logged.** An entity logs a warning when it receives a message that is not one of its commands and that its definition does not accept. The warning names the entity type, the entity ID and the message type.
* **TestKit.** `DeciderScenario` adds `Resumed()`, `ThenExecuted` and `ThenSent`. `DurableEntityTestKit` adds a `WorkflowRef` helper for hosted workflow tests.
* **Documentation.** The README is now a short overview. The guide is in `docs/`, one topic per page, with pages for workflows and workflow rules.

Not yet implemented: workflow retry policies, `Again` with a delay, child workflows, a scenario test kit for workflows, state and event subscriptions, entity contracts and proxies, source generation, and snapshot retention tests. `VerifyMessageSerialization` stays off by default in the TestKit until akkadotnet/akka.net#8910 is fixed.

Known issue: on Akka.NET 1.6.0-beta6, commands that arrive while a decision's asynchronous effect (`Run`, `Schedule` or `CancelTimer`) is running can be handled out of order. This comes from Akka.Persistence, and a fix is being prepared upstream.

#### 0.1.0-alpha.1 November 6th 2026 ####

First public release of Akka.Durable, an early-stage exploration of durable entities on Akka.NET. This is a proof of concept, not an official Akka.NET project, and breaking changes are expected between releases.

* **Durable entities without actors.** Describe an entity as an initial state plus `Decide` and `Evolve` functions. The runtime handles persistence, recovery, delivery and effects, so you never subclass an actor.
* **Decisions and effects.** `Decide` returns events to persist and effects to run afterwards. Effects run only after the events commit, in declaration order, and the entity handles no other command until they finish. `Persist`, `Reply`, `Run`, `Schedule`, `CancelTimer`, `Ignore`, `Unhandled`, `Stash` and `Stop` cover the outcomes.
* **Recovery that fails loudly.** An entity fails recovery on a journal entry or snapshot it can't interpret instead of continuing with missing state. `EntityOptions.SkipUnrecognizedJournalEntries` opts an entity out, logging an error per skipped entry.
* **Durable reminders.** `Schedule` stores the reminder through Akka.Reminders and delivers it back to the entity at least once. `DurableEntityReminderResolver` points Akka.Reminders at locally hosted entities.
* **Local and sharded hosting.** `WithDurableEntity` runs an entity type in a local host actor, or in an Akka.Cluster.Sharding region when you pass `ShardOptions`. `.Stop()` uses sharding's passivation protocol in both modes, so an entity that stops itself isn't restarted when remember-entities is enabled.
* **Idle passivation.** Entities passivate after `EntityOptions.PassivateIdleAfter` (default two minutes) without messages and reactivate from the journal on the next one. Set it to `TimeSpan.Zero` to disable.
* **Configurable shard count.** `EntityOptions.NumberOfShards` (default 100) lives on the entity definition so every node agrees on it.
* **Typed entity refs.** `IEntityRefs<TCommand>` hands out refs by entity ID without starting the entity. A ref's identity is the entity type plus the ID and survives the entity moving between nodes.
* **State reads.** `IDurableEntityRefs<TCommand, TState, TEvent>` adds `GetStateAsync`, which waits behind commands the entity already received and returns the state with the sequence number of the last applied event.
* **Serialization.** Commands, events, state and replies serialize through Akka.Serialization.V2 with stable manifests and field indexes. `WithDurableEntity` checks at startup that `TState`, `TCommand` and `TEvent` won't fall back to the default JSON serializer, and names the offending types if they would.
* **Akka.Hosting integration.** `AddDurableEntities` registers entity refs with DI; `WithDurableEntity` wires a definition into the actor system.
* **TestKit.** `Aaron.Akka.Durable.TestKit` adds `DeciderScenario` Given/When/Then helpers for pure decider tests, and `DurableEntityTestKit` for hosting entities against an in-memory journal with failure injection, in-memory reminders and DI.
* **Two packages.** `Aaron.Akka.Durable` carries the entity runtime, refs and hosting integration; `Aaron.Akka.Durable.TestKit` carries the test infrastructure. Both live in the `Akka.Durable` namespace.

Not yet implemented: durable workflows, state and event subscriptions, source generation, and snapshot retention tests. `VerifyMessageSerialization` stays off by default in the TestKit until akkadotnet/akka.net#8910 is fixed.
