namespace Akka.Durable.FSharp

open Akka.Durable

[<AutoOpen>]
module EntityDecisions =
    /// Finishes a decision with events or effects.
    let handled (decision: Handled<'Command, 'Event>) =
        decision.ToDecision()

    /// Acknowledges a command or outcome without events or effects.
    let ignored (ctx: DecisionContext<'State, 'Command, 'Event>) =
        Decision<'Command, 'Event>(ctx.Ignore())

    /// Defers a command or outcome until the entity releases its stash.
    let stash (ctx: DecisionContext<'State, 'Command, 'Event>) =
        Decision<'Command, 'Event>(ctx.Stash())

    /// Returns an unhandled decision with the types of the given entity.
    let unhandled (ctx: DecisionContext<'State, 'Command, 'Event>) =
        Decision<'Command, 'Event>(ctx.Unhandled())
