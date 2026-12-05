# Workflows

Part of the [Akka.Durable guide](../README.md#guide).

A workflow is a finite process that survives restarts. It starts once, moves through states that you define, and ends once with an outcome. Use an entity when something owns state for a long time and answers commands, such as an invoice. Use a workflow when something is a process with an end, such as a checkout: reserve stock, charge the card, finish.

A workflow is hosted as a durable entity, so it uses the same journal, the same hosting and the same effect handlers. You do not write `Decide` and `Evolve` for it. You write one table that says what each fact means in each state.

## What you write

You write four types and one `WorkflowDefinition`.

| Type | What it is |
|---|---|
| Input | The record the workflow starts with. It is available in every state. |
| States | Where the workflow is. Usually a union of records. |
| Facts | Everything that can arrive: answers to work, and messages from outside. The journal records facts. Usually a union. |
| Outcome | The ways the workflow can end. Usually a union. |

The definition holds these functions:

| Function | What it does |
|---|---|
| `Start` | Returns the state a new workflow begins in. |
| `Work` | Returns the work a state needs. |
| `Decide` | The fact table. Returns what a fact means in a state. |
| `Cancel` | Turns a cancel request into one of your facts. |
| `GaveUp` | Turns the notice "this work got no answer" into one of your facts. |

`WorkflowDefinition` also takes a `WorkflowTypeName`, and optional `EntityOptions`: the settings of the entity type that hosts the workflow.

### Example: a checkout

The checkout reserves stock, charges the card, and undoes the order when the charge is declined. Work that gets no answer sends the checkout to a person.

The types below leave out the serializer attributes, which [Serialization](#serialization) describes. The input and the states:

```csharp
public sealed record PlaceOrder(string Order, int Total);

public sealed record Reserving;
public sealed record Charging(string Reservation);
public sealed record Undoing(CheckoutOutcome Then);                 // compensate, then end with Then
public sealed record NeedsAttention(CheckoutState Was, string Why); // waits for a person

public readonly union CheckoutState(Reserving, Charging, Undoing, NeedsAttention);
```

The facts and the outcomes:

```csharp
public sealed record Reserved(string Reservation);
public sealed record OutOfStock;
public sealed record Charged(string Charge);
public sealed record Declined(string Reason);
public sealed record Undone;
public sealed record UndoRefused;
public sealed record WorkStuck(string What, GaveUpReason Reason);
public sealed record TicketOpened;
public sealed record CancelRequested(string Reason, string By);
public sealed record OperatorSaidRetry;
public sealed record OperatorSaidAbandon;

public readonly union CheckoutFact(
    Reserved, OutOfStock, Charged, Declined, Undone, UndoRefused, WorkStuck, TicketOpened,
    CancelRequested, OperatorSaidRetry, OperatorSaidAbandon);

public sealed record OrderPlaced(string Charge);
public sealed record OrderFailed(string Reason);
public sealed record OrderCancelled(string Reason);

public readonly union CheckoutOutcome(OrderPlaced, OrderFailed, OrderCancelled);
```

The effects are plain records. A handler runs each one:

```csharp
public sealed record ReserveStock(string Order);
public sealed record ChargeCard(string Order, int Total);
public sealed record UndoOrder(string Order);
public sealed record OpenSupportTicket(string Checkout, string Why);
```

`Work` returns the work that a state needs. Every effect is built from the state and the context. `ctx.Execute` makes one piece of work. `ctx.Nothing()` is for a state that only waits.

```csharp
public static WorkList<CheckoutFact> Work(CheckoutState state, WorkContext<PlaceOrder, CheckoutFact> ctx) =>
    state switch
    {
        Reserving => ctx.Execute(new ReserveStock(ctx.Input.Order)),
        Charging => ctx.Execute(new ChargeCard(ctx.Input.Order, ctx.Input.Total)),
        Undoing => ctx.Execute(new UndoOrder(ctx.Input.Order)),
        NeedsAttention attention => ctx.Execute(new OpenSupportTicket(ctx.Id.Value, attention.Why)),
    };
```

`Decide` is the fact table. It has one arm for every pair of state and fact. It has no catch-all arm. A pair that should not happen is written out and answered with `ctx.Unexpected()`. See [Workflow rules](workflow-rules.md).

```csharp
public static Transition<CheckoutState, CheckoutOutcome> Decide(
    CheckoutState state, CheckoutFact fact, DecideContext<PlaceOrder, CheckoutState, CheckoutOutcome> ctx) =>
    (state, fact) switch
    {
        (Reserving, Reserved reserved) => ctx.Next(new Charging(reserved.Reservation)),
        (Reserving, OutOfStock) => ctx.Finish(new OrderFailed("out of stock")),

        (Charging, Charged charged) => ctx.Finish(new OrderPlaced(charged.Charge)),
        (Charging, Declined declined) => ctx.Next(new Undoing(new OrderFailed(declined.Reason))),

        (Undoing undoing, Undone) => ctx.Finish(undoing.Then),
        (Undoing, UndoRefused) => ctx.Again(),

        // Work that got no answer: a person decides. The state it came from is kept.
        (Reserving or Charging or Undoing, WorkStuck stuck) =>
            ctx.Next(new NeedsAttention(state, $"{stuck.What} {stuck.Reason}")),
        (NeedsAttention, TicketOpened) => ctx.Stay(),
        (NeedsAttention, WorkStuck) => ctx.Stay(),

        // A person decides what happens to a checkout that needs attention.
        (NeedsAttention attention, OperatorSaidRetry) => ctx.Next(attention.Was),
        (NeedsAttention attention, OperatorSaidAbandon) => ctx.Next(new Undoing(new OrderFailed(attention.Why))),

        // A cancel undoes the order, unless it is already being undone or waits for a person.
        (Reserving or Charging, CancelRequested cancel) => ctx.Next(new Undoing(new OrderCancelled(cancel.Reason))),
        (Undoing or NeedsAttention, CancelRequested) => ctx.Stay(),

        // Pairs that should not happen, written out so that a new state or fact does not compile until it is placed.
        (Reserving, Charged or Declined or Undone or UndoRefused or TicketOpened) => ctx.Unexpected(),
        (Charging, Reserved or OutOfStock or Undone or UndoRefused or TicketOpened) => ctx.Unexpected(),
        (Undoing, Reserved or OutOfStock or Charged or Declined or TicketOpened) => ctx.Unexpected(),
        (NeedsAttention, Reserved or OutOfStock or Charged or Declined or Undone or UndoRefused) => ctx.Unexpected(),
        (Reserving or Charging or Undoing, OperatorSaidRetry or OperatorSaidAbandon) => ctx.Unexpected(),
    };
```

A handler runs one kind of effect and returns one of your facts. It is an `IEffectHandler<TEffect, TFact>`, the same interface that entities use:

```csharp
public sealed class ChargeCardHandler(IPaymentGateway gateway) : IEffectHandler<ChargeCard, CheckoutFact>
{
    public async Task<CheckoutFact> HandleAsync(ChargeCard effect, EffectDelivery delivery, CancellationToken cancellationToken)
    {
        var result = await gateway.ChargeAsync(effect.Order, effect.Total, idempotencyKey: delivery.Id.Value, cancellationToken);
        return result.Approved ? new Charged(result.ChargeId) : new Declined(result.Reason);
    }
}
```

`IPaymentGateway` is your own service. It is not part of Akka.Durable. A decline is an expected failure, so the handler returns it as the fact `Declined`. `delivery.Id` is the id of this piece of work, for example `checkouts/c-9/2.0`: the workflow type and id, the entry and the position in the work list. It is the same each time it is read, so it can be an idempotency key. Register the handler with `services.AddWorkflowEffectHandler<ChargeCard, CheckoutFact, ChargeCardHandler>()`; one handler per effect type.

The definition puts it together:

```csharp
public static readonly WorkflowDefinition<PlaceOrder, CheckoutState, CheckoutFact, CheckoutOutcome> Definition =
    new(new WorkflowTypeName("checkouts"),
        InitialState: _ => new Reserving(),
        Work,
        Decide,
        Cancel: request => new CancelRequested(request.Reason, request.By),
        GaveUp: failure => new WorkStuck(failure.What, failure.Reason));
```

`failure` is a `WorkGaveUp`. `What` is the name of the effect type, or for a `Send`, the name of the command's type. `Reason` is a `GaveUpReason`. `Error` holds the failure's message when there is one.

## Transitions

`Decide` returns a transition. Build one with the `ctx` that `Decide` receives.

- `ctx.Next(state)` moves to a state and issues that state's work.
- `ctx.Finish(outcome)` ends the workflow with an outcome.
- `ctx.Stay()` changes nothing. Use it for a duplicate, or for a fact that no longer matters.
- `ctx.Again()` keeps the state and issues its work again. It is the deliberate way to repeat work.
- `ctx.Again(after)` keeps the state and issues its work again once `after` has passed. See [Again after a delay](#again-after-a-delay).
- `ctx.Unexpected()` is for a pair of state and fact that should not happen. The fact is journaled and a warning is logged. The state does not change.

The journal records every fact, including those answered with `Stay` or `Unexpected`.

## Work is issued once

When a workflow enters a state, the library issues that state's work one time. It does not issue it again on its own, unless the handler was registered with a retry policy: see [Retry policies on work](#retry-policies-on-work).

Sometimes work gets no answer. The workflow then receives the give-up fact: the fact that your `GaveUp` function returns. The fact table decides what it means. This happens in these cases:

| Case | `GaveUpReason` |
|---|---|
| The handler throws. | `Failed` |
| No handler is registered for the effect. This is a deployment mistake: an error is logged that names the effect type, the `AddWorkflowEffectHandler<...>` call to add and the workflow. `Error` says the same. | `Failed` |
| The entity type that a `Send` is for is not hosted. | `Failed` |
| The entity does not reply to a `Send` within `EntityOptions.WorkTimeout`. | `TimedOut` |
| The handler does not answer within `EntityOptions.WorkTimeout` (30 seconds by default). | `TimedOut` |
| The workflow restarted after it entered the state and before the answer arrived. | `Interrupted` |

For `Interrupted`, the work may have run, may have run in part, or may not have run. Nothing runs again after the restart. The workflow receives the give-up fact for the work that had no answer.

No answer does not mean the work did not happen. A charge can go through and its reply be lost. The table chooses what to do. [Workflow rules](workflow-rules.md) lists the four choices.

The checkout sends every give-up fact to `NeedsAttention`. That state opens a support ticket and waits for a person.

To set the time one attempt may take, pass options to the definition:

```csharp
Checkout.Definition with { Options = EntityOptions.Default with { WorkTimeout = TimeSpan.FromSeconds(10) } }
```

## Retry policies on work

A handler registered with a retry policy is attempted again when an attempt fails. The policy is the same as for an entity's effects (see [Effects](effects.md#retry-policies-the-outbox)), and it is written in the same place, once for each effect type, where the handler is registered:

```csharp
// at startup
services.AddWorkflowEffectHandler<ChargeCard, CheckoutFact, ChargeCardHandler>(
    Retry.Backoff(first: TimeSpan.FromSeconds(2), max: TimeSpan.FromMinutes(1), attempts: 6));

// in Work: nothing about delivery
Charging => ctx.Execute(new ChargeCard(ctx.Input.Order, ctx.Input.Total)),
```

Registering a handler with a policy is your statement that the handler is safe to repeat. An attempt can do its work and lose its answer, so the handler can run more than once for one piece of work. `ctx.Execute` takes no policy. A handler registered without one is attempted once, as described above. A `Send` to an entity and a timer have no policy.

**The idempotency key.** The handler gets an `EffectDelivery`. `delivery.Id` is the same on every attempt of one piece of work, also after a restart: `"{workflow type}/{workflow id}/{entry}.{position}"`, for example `"checkouts/c-9/3.0"`. Give `delivery.Id.Value` to the other system as the idempotency key, so that a repeated attempt does not charge twice. `delivery.Attempt` counts from 1.

```csharp
public sealed class ChargeCardHandler(IPaymentGateway gateway) : IEffectHandler<ChargeCard, CheckoutFact>
{
    public async Task<CheckoutFact> HandleAsync(ChargeCard effect, EffectDelivery delivery, CancellationToken ct)
    {
        var result = await gateway.ChargeAsync(effect.Order, effect.Total, idempotencyKey: delivery.Id.Value, ct);
        return result.Approved ? new Charged(result.ChargeId) : new Declined(result.Reason);
    }
}
```

What the library does with a policy:

- **A failed attempt** is an exception, a time-out, or an answer with no fact in it. A fact is never retried: `Declined` is an answer. To ask for another attempt, throw.
- **The next attempt** is due at the time of the failure plus the policy's wait. That date is journaled with the failure, and it is a date in the workflow's reminder. So a restart keeps it, and a passivated workflow is woken for it.
- **Each attempt after the first is journaled before it runs.** A restart does not reset the count.
- **Between two attempts nothing is in flight.** A fact from outside, a cancel or a timer of the state is decided at once, not held.
- **A move to another state ends the retries** of the work it leaves behind: a timer, a fact from outside or a cancel that moves the workflow on, or finishes it. A pending attempt never runs, and a late answer of that work, from any attempt, is dropped. `Decide` gets one answer or one give-up for each piece of work.
- **After a restart**, an attempt that had no answer counts as an attempt. With a policy, the work is issued again when the next attempt is due: the attempt's start, plus `WorkTimeout`, plus the policy's wait. Without a policy, the workflow gets `Interrupted`, as before.
- **When a limited policy runs out**, the workflow receives the give-up fact with `GaveUpReason.RetriesExhausted`. `WorkGaveUp.Attempts` says how many attempts were made, and `Error` holds the last failure. `Retry.UntilAcknowledged` never gives up.
- **`Again` starts the count again.** It is a new entry, so it also has a new id.

### A business schedule is not a retry policy

A retry policy is for a call that failed for a technical reason and is safe to repeat: the gateway was down. It has no meaning for the business, and the table does not see the attempts. A schedule that the business decides, such as payment reminders after 7, 14 and 30 days, is not a retry policy. Write it as states and timers, so each step is a fact in the journal and the table decides what happens next:

```csharp
// A technical retry: the same call again, until the gateway answers.
services.AddWorkflowEffectHandler<SendReminder, CampaignFact, SendReminderHandler>(
    Retry.Backoff(first: TimeSpan.FromSeconds(5), max: TimeSpan.FromMinutes(5), attempts: 5));

// A business schedule: the dunning ladder, in states and timers.
public static WorkList<CampaignFact> Work(CampaignState state, WorkContext<Invoice, CampaignFact> ctx) =>
    state switch
    {
        Waiting w => ctx.Timer(ctx.Input.DueAt.AddDays(w.Step switch { 1 => 7, 2 => 14, _ => 30 }), new ReminderDue()),
        Reminding r => ctx.Execute(new SendReminder(ctx.Input.Id, r.Step)),
        // ...
    };
```

## Again after a delay

`ctx.Again(after)` keeps the state and issues its work again once `after` has passed. Use it to ask a service again that is not ready yet: the answer `NotReadyYet` is a fact, so the table decides to ask again in a minute.

```csharp
(Provisioning, NotReadyYet) => ctx.Again(after: TimeSpan.FromMinutes(1)),
```

- The time is journaled with the decision, and it is a date in the workflow's reminder. So it survives a restart, and a passivated workflow is woken for it.
- Until the work is issued, nothing is in flight. A fact from outside, a cancel or a timer is decided at once. A move to another state drops the repeat.
- The state's timers do not move. A timer is counted from when the workflow entered the state, as always.
- `after` must be positive. `ctx.Again()` with no delay issues the work at once, as before.
- `Again(after)` is for a deliberate repeat that the table decides. For a call that failed, use a retry policy on its handler.

## Sending a command to an entity

`Work` can send a command to a durable entity with `ctx.Send`. The entity's reply becomes one of the workflow's facts. You do not write an effect record or a handler.

```csharp
// The command declares its entity's command protocol and its reply type.
public sealed record RecordSettlement(decimal Amount) : IReplies<InvoiceCommand, SettlementRecorded>
{
    public InvoiceCommand ToCommand() => new(this);
}

public static WorkList<BillingFact> Work(BillingState state, WorkContext<Billing, BillingFact> ctx) =>
    state switch
    {
        Recording r => ctx.Send(new EntityId(ctx.Input.Invoice), new RecordSettlement(r.Amount), reply => new InvoiceRecorded(reply.Number)),
        // ...
    };
```

`Send` takes the entity's ID, the command, and a function that turns the reply into a fact. The compiler reads the command protocol and the reply type from the command's `IReplies<TCommand, TReply>`, so you write no type arguments. The entity type is found by its command protocol. Host it in the same actor system with `WithDurableEntity`.

A send is work, like `Execute`:

- The command is sent once. The library does not send it again.
- Facts from outside are held while the send has no reply.
- If the entity sends no reply within the time limit for work, the work times out. The workflow receives the give-up fact with `TimedOut`.
- If the entity type is not hosted, the workflow receives the give-up fact with `Failed`. The error names the command protocol.
- If the function that turns the reply into a fact throws, or returns no fact, the workflow receives the give-up fact with `Failed`. The entity has applied the command by then.

After a give-up, the command may or may not have been applied. The entity can journal its event and the reply can still be lost. So the entity must answer a repeated command safely. For example, it can reply with the result it recorded the first time.

The work is plain data. Its effect is a `SendEffect` that holds the command protocol, the target and the command. Two sends are equal when their target and command are equal. The function that turns the reply into a fact is not compared. A test can check what `Work` returns without an actor system.

`Send` works for durable entities only. To call any other actor or service, use `Execute` with a handler.

## Timers, and several things in one state

A state can wait for a point in time. `ctx.Timer` takes a duration or a date, and the fact to deliver when it is due:

```csharp
public static WorkList<CampaignFact> Work(CampaignState state, WorkContext<Invoice, CampaignFact> ctx) =>
    state switch
    {
        Waiting => ctx.Timer(ctx.Input.DueAt, new DueDateReached()),
        Reminding reminding => ctx.Execute(new SendReminder(ctx.Input.Id, reminding.Number)),
        Pausing => ctx.Timer(ctx.Input.Pause, new PauseOver()),
        Escalating => ctx.All(
            ctx.Execute(new NotifyCollections(ctx.Input.Id)),
            ctx.Timer(ctx.Input.Grace, new GraceOver())),
    };
```

- A duration is counted from the time the workflow entered the state. That time is journaled, so the timer does not move when `Work` is called again.
- `ctx.All` gives a state several things at once: here a piece of work and a time limit for it.
- When the workflow leaves a state, that state's timers are gone. There is nothing to cancel.

Work and a wait are different. An `Execute` or a `Send` is work: it expects an answer within `WorkTimeout`, and it holds facts from outside while it has none. A timer is a wait: it can last months, it never gives up, and it holds nothing. A fact from outside that arrives while a workflow only waits is decided at once. A timer is decided when it is due and the workflow is at rest, with no work in flight. A timer that comes due while work is in flight is decided when the work settles, if the workflow is still in that state. A timer belongs to its state: once the workflow leaves the state, the timer never fires.

### The reminder

Each workflow has one durable reminder, stored through Akka.Reminders. It is due at the earliest time the workflow needs to do something: the next timer, the next attempt of work with a retry policy, the end of an `Again(after)`, or the time by which work in flight must have answered. While work is in flight, its timers do not count, because a timer is decided only once the work settles. So a workflow hosts only with Akka.Reminders configured.

A workflow that waits only for facts from outside has no reminder. Nothing wakes it until a fact arrives.

When a decision finishes the workflow, the same decision cancels its reminder, so a finished workflow leaves none behind. If the reminder store refuses the cancel, the finish still succeeds: a wake that arrives later finds a closed workflow and is ignored.

The journal write comes first. Then, before any work is issued and before any reply is sent, the reminder is stored for the state the workflow is now in. Storing it again replaces the old one, so the old reminder stays in place until the journal has the new state.

When a process dies after the journal write and before the reminder is stored, recovery fixes it: whatever activates the workflow next makes it store the reminder for the state it recovered.

The reminder also wakes a workflow whose process died in the middle of a call. Nobody has to send it a message. The workflow recovers, the interrupted work gives up, and the table decides. Work with a retry policy is attempted again instead.

A reminder can arrive a little early: Akka.Reminders fetches reminders that are due within its `MaxSlippage` (5 seconds by default). A timer due by the time the reminder was stored for is then decided at once. So a timer can fire up to `MaxSlippage` early, never more, and one timer wakes the workflow once.

When the reminder cannot be stored, because the reminder store is down, the fact is already journaled, but nothing after it happens: no work is issued and the caller gets no reply. The workflow restarts and tries again each time it recovers. When the store is back, the reminder is stored, and the work that was never issued gives up as interrupted. The workflow cannot tell work that was not issued from work that was issued and lost, so the table decides, as for any interrupted work. A caller that got no reply can send the fact again.

While the store is down, a workflow that hit this restarts at once, again and again, until the store is back. Each restart replays the journal and logs an error.

## Facts from outside

A fact does not have to be the answer to work. Code outside the workflow can send one:

- `Notify(fact)` sends one of the workflow's facts.
- `Cancel(reason, by)` asks the workflow to stop. Both are required. `by` says who or what asked. Use an id, such as a user id or a service name, not a person's name or e-mail address, because the value goes into the journal and the log. Your `Cancel` function turns the request into a fact, and the table decides what it means in the current state. A cancel is not an outcome until the table finishes the workflow. A running workflow logs each cancel at information level, with the reason and who asked.
- `Accepts<TMessage>(wrap)` on the definition says how a message of another type becomes a fact. An existing actor can then send its own message type to the workflow's address. It gets no reply. A message of a type that the definition does not declare is refused, and a warning is logged.

```csharp
public static readonly WorkflowDefinition<PlaceOrder, CheckoutState, CheckoutFact, CheckoutOutcome> WithOperatorTool =
    Definition.Accepts<OperatorDecision>(decision =>
        decision.Retry ? new OperatorSaidRetry() : new OperatorSaidAbandon());
```

`OperatorDecision` is a record with a `bool Retry`. It belongs to an operator tool and is not one of the checkout's facts.

`Notify` and `Cancel` return a `DeliveryResult` with four possible replies:

| Reply | Meaning |
|---|---|
| `Delivered` | The fact was journaled and decided. |
| `Held` | The fact was journaled while work was in flight. It is decided when that work settles. |
| `WorkflowNotStarted` | The workflow was never started. Nothing was journaled. |
| `AlreadyFinished<TOutcome>` | The workflow has finished and is closed. Nothing was journaled. The reply carries the outcome. |

A fact is journaled before the caller gets its reply. A fact that is held survives a restart.

### Facts that arrive while work is in flight

Work is in flight when an attempt at a piece of the current state's work has no answer yet. Work that waits for its next attempt, or for the end of an `Again(after)`, is not in flight. A fact that arrives while work is in flight is held. When the work settles, the library decides facts in this order:

1. The work's own fact.
2. Each held fact, in the order it arrived.
3. Only then, the work of the state where those decisions ended.

The work of a state that the workflow passes through on the way is not issued. Only the state where the decisions end gets its work issued.

**A finish waits for the held facts.** When the work's fact leads to `Finish` and facts are held, the finish does not take effect yet. The work is settled, and `Decide` gets each held fact first, in the order it arrived, in the state the workflow is in:

- If a held fact moves the workflow on (`Next`, `Again`, or its own `Finish`), that transition is taken. The first finish does not happen.
- If no held fact moves it (each one is `Stay` or `Unexpected`), the workflow finishes with the outcome of the work's fact. An `Unexpected` fact is logged at warning level, as always.
- A held cancel is a held fact like the others: it reaches `Decide` through your `Cancel` function.
- Other work of the same state that is still in flight does not delay this. The finish ends that work, so the held facts are decided at once. If a held fact keeps the state, the workflow still finishes, and the answer of the other work is dropped.

All of this is one journal write, after the held facts. A restart before it keeps the held facts; a restart after it does not decide them again.

**A late answer is dropped.** An answer to work of a state the workflow has left, or of an entry that `Again` replaced, is not decided and not held. `Decide` never gets it, so a fact type that several pieces of work share (a plain "done") is not taken as the answer to the current work. The library logs it at debug level.

The sender of a held fact gets `Held`. A fact that arrives after the finish gets `AlreadyFinished<TOutcome>`, and nothing is journaled.

For example, the state "report the final failure" has a report in flight. The payment processor sends a late success. It is held, and the processor gets `Held`. The report is acknowledged, and the table decides `Finish(FailedForGood)` for it. Before that finish takes effect, `Decide` gets the held success in the same state. If the table moves on for it, for example to "refund the failure fee", the workflow runs on and does not finish as failed. If the table keeps the state, the workflow finishes as `FailedForGood`. A success that arrives after that gets `AlreadyFinished`, and the processor knows it must go another way.

## Hosting and calling

Hosting is the same as for entities. See [Hosting](hosting.md). Call `AddDurableEntities` on the service collection, register one handler for each effect type, register the serializer, and host the workflow type with `WithDurableWorkflow`:

```csharp
builder.Services.AddDurableEntities();
builder.Services.AddWorkflowEffectHandler<ReserveStock, CheckoutFact, ReserveStockHandler>();
builder.Services.AddWorkflowEffectHandler<ChargeCard, CheckoutFact, ChargeCardHandler>();
builder.Services.AddWorkflowEffectHandler<UndoOrder, CheckoutFact, UndoOrderHandler>();
builder.Services.AddWorkflowEffectHandler<OpenSupportTicket, CheckoutFact, OpenSupportTicketHandler>();

builder.Services.AddAkka("shop", (akka, sp) =>
{
    // Configure an Akka.Persistence journal / snapshot store and Akka.Reminders here.

    akka.WithCustomSerializer(CheckoutSerializer.CreateSerializerDetails);
    akka.WithDurableWorkflow(Checkout.Definition);
    // or, in a cluster:
    // akka.WithDurableWorkflow(Checkout.Definition, new ShardedHosting { Role = "shop" });
});
```

Without `ShardedHosting`, the workflow type runs in a local host actor in this process. With it, the workflow type runs in a shard region. `ShardedHosting` has the same settings as for entities.

One actor system hosts at most one workflow type for each set of input, state, fact and outcome types. `WithDurableWorkflow` rejects a second one.

To call a workflow, inject `IWorkflowRefs<TInput, TState, TFact, TOutcome>`. The type arguments are those of the `WorkflowDefinition`, in the same order. Its refs can start a workflow, read it, wait for its outcome, cancel it, and `Notify` it with a fact.

The four types must match a hosted workflow type. If they do not, for example because `TState` is not the definition's state type, `Get` throws `InvalidOperationException`, and the message names the four types.

```csharp
public sealed class CheckoutService(IWorkflowRefs<PlaceOrder, CheckoutState, CheckoutFact, CheckoutOutcome> checkouts)
{
    public async Task<CheckoutOutcome> PlaceAsync(string order, int total, CancellationToken ct)
    {
        var checkout = checkouts.Get(new WorkflowId(order));

        var started = await checkout.Start(new PlaceOrder(order, total), ct);
        if (started.Value is AlreadyFinished<CheckoutOutcome> finished)
            return finished.Outcome;

        return await checkout.WaitForOutcome(ct);
    }
}
```

Getting a ref is cheap. It does not start or activate the workflow.

**You choose the workflow id.** Choose it from something durable, such as the order number. A retried `Start` then reaches the same workflow. **An id is used once.** A finished workflow is closed. It cannot start again.

`Start` returns one of three replies:

| Reply | Meaning |
|---|---|
| `Started` | This call began the run. |
| `AlreadyRunning` | A workflow with this id is running. Nothing changed. |
| `AlreadyFinished<TOutcome>` | A workflow with this id has finished. The reply carries its outcome. |

`GetStateAsync` reads the workflow the way an entity is read. It returns a `StateSnapshot<WorkflowStatus<TState, TOutcome>>`. Its `State` is the condition the workflow is in, one of:

- `WorkflowNotStarted`.
- `WorkflowRunning<TState>`, with `State` (the state the workflow is in) and `Since` (when the workflow entered it).
- `WorkflowFinished<TOutcome>`, with `Outcome` and `At`. The outcome type says how the workflow ended.

The read is queued behind commands the workflow has already received. It is answered after their facts are journaled. It does not wait for the workflow's work, so it can return while work is in flight.

`SequenceNr` is the sequence number of the journal of the entity that hosts the workflow. It grows with each event the workflow journals: the start, each decided fact, each held fact, and the finish that waited for held facts. Compare it with an earlier read to see whether anything changed. It is not a count of state changes: a fact that keeps the state also adds one.

`WorkflowRunning<TState>.State` has your state type, as you typed it in the definition. When the state type is a C# union, `State` is the union value, not the case it holds. So a `switch` expression over it is checked by the compiler, as the fact table is. Write no catch-all arm. Then the compiler reports a state that you add later, until the reader handles it:

```csharp
public sealed class CheckoutStatus(IWorkflowRefs<PlaceOrder, CheckoutState, CheckoutFact, CheckoutOutcome> checkouts)
{
    public async Task<string?> DescribeAsync(string order, CancellationToken ct)
    {
        var snapshot = await checkouts.Get(new WorkflowId(order)).GetStateAsync(ct);
        if (snapshot.State.Value is WorkflowRunning<CheckoutState> running)
        {
            return running.State switch
            {
                Reserving => $"Reserving stock since {running.Since}.",
                Charging charging => $"Charging the card, reservation {charging.Reservation}.",
                Undoing undoing => $"Undoing the order, then {undoing.Then.Value}.",
                NeedsAttention attention => $"Waiting for a person: {attention.Why}.",
            };
        }

        return null; // not started, or finished
    }
}
```

If you remove the `NeedsAttention` arm, the compiler reports CS8509: the switch expression does not handle all possible values. CS8509 is a warning, so treat warnings as errors to make it fail the build. A `switch` statement is not checked in this way, so use a `switch` expression.

`StateName` is the name of the record the state holds. For a union, it is the name of the case it holds, also when that case is a union itself. Use it for logs and simple displays, not to read the state's data.

`WaitForOutcome(cancellationToken)` waits until the workflow has finished, then returns the outcome. The token is required: it is the time limit, and when it fires the wait throws `OperationCanceledException`. The wait does not read the workflow again and again. It subscribes, and the workflow sends its new condition after each change. It throws `InvalidOperationException` when the workflow has not been started.

`WaitForStateAsync(until, cancellationToken)` and `WatchStateAsync(cancellationToken)` work as they do for an entity, with the `WorkflowStatus<TState, TOutcome>` that `GetStateAsync` gives. `WatchStateAsync` ends after the `WorkflowFinished<TOutcome>` snapshot, because a finished workflow does not change. A fact that keeps the state still gives a snapshot, with the same status and a higher `SequenceNr`. The guarantee, and what it is not, are in [Reading state](reading-state.md#waiting-for-a-state-and-watching-it).

```csharp
await foreach (var snapshot in checkouts.Get(new WorkflowId(order)).WatchStateAsync(ct))
{
    if (snapshot.State.Value is WorkflowRunning<CheckoutState> running)
        await ShowProgressAsync(running.StateName, ct);
}
```

`DurableEntityTestKit` has a `WorkflowRef<TInput, TState, TFact, TOutcome>(id)` helper that returns the same ref in a test.

### From an entity

An entity does not inject refs. It starts, notifies and cancels a workflow from a decision, with `Start`, `Notify` and `Cancel`, and declares the workflow type on its definition with `Uses`. The library completes a start, also after a restart. See [Starting a workflow from an entity](starting-a-workflow-from-an-entity.md).

```csharp
ctx.Persist(new InvoiceIssued(v.Request.Total, v.Request.Recipient, ctx.UtcNow))
    .Start(ReminderCampaign.Definition, CampaignOf(ctx.EntityId), new CampaignInput(ctx.EntityId.Value, ctx.UtcNow.AddDays(30)))
```

## Serialization

Register a serializer for your own four types: input, state, fact and outcome. You do not register one for anything else. The library's own messages already have a serializer, and they carry your values inside them.

`WithDurableWorkflow` checks this at startup. If one of the four types would fall back to the default serializer, the host fails to start and the error names the type. A workflow's effect records are not journaled, so they need no serializer: the workflow's state says what its work is.

Mark each type with `[AkkaSerializable(Manifest = "...")]`, and each union as well as its cases. The rules for how to do this, and for how to change the types later, are in [Serialization](serialization.md).

## F#

A workflow can be written in F#, with discriminated unions for the states, the facts and the outcomes. The functions of the definition are plain F# functions, and an incomplete `match` in `decide` fails the build in a project that treats warnings as errors. Three things differ from C#.

**One piece of work needs `ToWorkList()`.** C# converts one piece of work to a work list without a call. F# has no implicit conversions:

```fsharp
let work (state: CheckoutState) (ctx: WorkContext<PlaceOrder, CheckoutFact>) : WorkList<CheckoutFact> =
    match state with
    | Reserving -> ctx.Execute({ ReserveStock.Order = ctx.Input.Order }).ToWorkList()
    | Charging _ -> ctx.Execute({ ChargeCard.Order = ctx.Input.Order; Total = ctx.Input.Total }).ToWorkList()
```

**Match on the typed state to read it.** A status read gives the state as the F# value, so a caller matches on it. Do not use the state's name for this. `WorkflowRunning.StateName` is the name of the state's type, and an F# case that has no fields has no type of its own: it is reported by the name of the union, "CheckoutState" for `Reserving`.

**The types need a serializer you write.** The serializer generator described in [Serialization](serialization.md) reads C# only. An F# workflow needs its own Akka.NET serializer for its four types before it can be hosted. Akka.Durable's F# tests call the definition's functions directly and do not host the workflow.

## Not available yet

These are not in Akka.Durable today:

- A workflow that starts another workflow. An entity can start one: see [Starting a workflow from an entity](starting-a-workflow-from-an-entity.md).
- The outcome of a workflow delivered to the entity that started it. The workflow does not record who started it.
- A scenario test kit for workflows, like `DeciderScenario` for entities. Test a workflow through the hosted `DurableEntityTestKit`. You can test `Decide` and `Work` as plain functions too.

---

Next: [Workflow rules](workflow-rules.md)
