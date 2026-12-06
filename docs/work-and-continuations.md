# Work and continuations

Part of the [Akka.Durable guide](../README.md#guide).

An entity decides what changed and what work should follow. `Decide` returns a value. It stays synchronous. The entity writes its events and work in one journal write. The runtime sends the work after that write succeeds.

## Call a service

Give the entity's work type a short name. Type the service parameter in the lambda. The compiler infers the service, the result and the value passed to the continuation.

```csharp
using PaymentWork = Akka.Durable.Work<PaymentState, PaymentCommand, PaymentEvent>;

static PaymentWork Charge(ChargeAttempt attempt) =>
    PaymentWork.Call((ICardPayments service) =>
            service.Confirm(attempt.PaymentId, attempt.Id, Durable.Token),
        Retry.Backoff(TimeSpan.FromSeconds(1), TimeSpan.FromMinutes(1), 4),
        with: attempt,
        @while: StillCharging,
        notAfter: attempt.ExpiresAt,
        then: OnConfirmed,
        gaveUp: OnConfirmationGaveUp)
    .Describe("Confirm the charge so the invoice can be paid.");
```

Attach the work to a decision with `ctx.Persist(new ChargeRequested(attempt)).Then(Charge(attempt))`. When there are no events to write, start with `ctx.Then(Charge(attempt))`. Several items in one `Then` can run in any order. To order two calls, issue the second call from the first call's continuation.

The journal holds the operation name and the evaluated arguments. `Durable.Token` supplies the cancellation token for the current attempt. `Durable.Delivery` supplies the attempt number and work ID. Each attempt resolves the service from a fresh dependency injection scope. A service method can await several calls. Make each call safe to repeat, because a retry runs the whole method again.

## Continue the decision

A result goes to a named static method. It takes the current state, the typed answer, the value from `with:` and the decision context. The give-up method takes the state, the value from `with:` and the context. It can also take a `WorkGiveUpReason` as its second parameter, between the state and `with:` value. Use a plain serializable value for `with:` to identify the attempt that issued the work.

Return a decision from each continuation. Match every case of a closed state or answer union. Use `ctx.RetryLater()` in a continuation when the answer calls for another attempt of the same work.

`Retry.UntilAcknowledged` retries without an attempt limit. A call with no policy starts at one second and backs off up to one minute. `Retry.Backoff` limits the number of attempts. `Retry.Once` allows one attempt. Both bounded policies require `gaveUp:`.

The runtime checks `@while` against the current state before each try. A false guard ends the work with `GuardRejected`. The runtime allows a try at `notAfter`. A later try ends the work with `DeadlineExpired`. When the last allowed attempt fails or asks to retry, the reason is `RetriesExhausted`.

## Send work to an entity or workflow

- `TargetEntity.At(id).Ask(command)` sends an entity command. Use `PaymentWork.Ask(target, command, policy, then: ...)` to bind a continuation to the command's reply type. With no continuation, any reply acknowledges the work.
- `SomeWorkflow.Of(id).Signal(signal)` sends a case from that workflow's signal protocol. Delivery continues until the workflow acknowledges it.
- `SomeWorkflow.Start(id, input)` starts a workflow by ID. The start acknowledgement settles the work. `InvoiceWork.Start(workflow, id, input, then: OnOutcome)` waits for the outcome and gives it to the continuation.

## Keep stored names stable

Pin a method with `[DurableOperation("payments.confirm.v1")]` or `[DurableContinuation("payments.confirmed.v1")]`. A pin identifies the method after a rename or a move to another type or assembly. Keep its signature compatible. Without a pin, the stored identity includes the type, assembly, method name and signature.

The host indexes operation pins on registered DI service contracts. Add these registrations alongside `AddDurableEntities`. It finds continuation pins on the types used by hosted definitions and DI registrations. On the JIT it also scans their assemblies that reference Akka.Durable. This covers static helpers beside the entity or service. Duplicate pins fail at startup.

Use `akka.WithDurableMethodContainer(typeof(PaymentContinuations))` to include a helper outside those assemblies. Native AOT discovers pins on the known types and explicit method containers. In a trimmed build, add a container registration to preserve methods that only stored work still references.

Register the service in the host. A missing service or an anonymous continuation fails the decision before it is written. If recovery cannot find a stored name, the entity stops and reports that name. Use an Akka.Persistence read adapter to update stored work during recovery. Use the pending-work read to find the operations and continuations that still have work.

Use `.Describe(...)` to give stuck-work alerts the business context. By default, the runtime alerts after about ten minutes of failing tries, then about once an hour.

## Workflow lifetimes

A durable workflow keeps its progress across a process restart. Its deadlines use the reminder store. Temporary workflows are planned for alpha.4. They keep progress in memory and release their resources on completion. A temporary run loses its progress when the process stops. Entity start work targets durable workflows.
