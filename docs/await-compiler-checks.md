# Compiler checks for await workflows

The `Aaron.Akka.Durable` package includes two C# analyzer errors for await workflows.

- **ADW001** reports an `await` of an ordinary task or other ordinary awaitable in a method with a
  `WorkflowAwaitContext` parameter. Await a workflow operation directly, or await a call to an async
  local function declared inside the phase. The analyzer checks the local function's own awaits too.
- **ADW002** reports a missing case or a common unguarded catch-all in a switch expression over a
  workflow signal. The check covers phases and helpers in the type that declares the
  `AwaitWorkflow` field or property. Missing cases are errors even when the compiler's
  **CS8509** diagnostic stays a warning.

Write one arm for each signal case. ADW002 checks discard, `var`, and whole-signal type patterns
in switch expressions. For a switch statement directly over `await flow.Receive()`, it checks
catch-alls including `default`. Use a switch expression to get the missing-case check.
ADW002 matches the expression's static signal type. A switch through an erased type such as
`object` or in a helper on another type is outside its scope.

Keep phase code deterministic and put external work in the entity's effects. The checks cover
visible syntax. They cannot establish whether an ordinary method call has side effects or prove
that a phase stays compatible across releases.
