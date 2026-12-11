module Akka.Durable.FSharp.Tests.Protocol.CalculatorProtocol

open Akka.Durable
open Akka.Serialization.V2

type ICalculatorPayload = interface end

[<AkkaSerializable(Manifest = "calculator-reply-v1")>]
type Reply =
    | Accepted of int
    | Rejected of WorkGiveUpReason
    interface ICalculatorPayload

[<AkkaSerializable(Manifest = "calculator-command-v1")>]
type Command =
    | Add of Request
    | AddAfterFirst of DeferredRequest
    | Clear
    | Check
    interface ICalculatorPayload
and [<AkkaSerializable>] Request =
    { [<AkkaField(1)>] Amount: int }
    interface IReplies<Command, Reply>
and [<AkkaSerializable>] DeferredRequest =
    { [<AkkaField(1)>] DeferredAmount: int }

[<AkkaSerializable(Manifest = "calculator-event-v1")>]
type Event =
    | Added of int
    | Cleared
    interface ICalculatorPayload

[<AkkaSerializable(Manifest = "calculator-state-v1")>]
type State =
    | Empty
    | Total of int
    interface ICalculatorPayload

type Outcome = Computed of Request * int | Failed of Request * WorkGiveUpReason

[<AkkaSerializable(Manifest = "calculator-compute-v1")>]
type Compute =
    { [<AkkaField(1)>] Request: Request }
    interface ICalculatorPayload

[<AkkaSerializable(Manifest = "calculator-notify-v1")>]
type NotifyTotal =
    { [<AkkaField(1)>] Total: int }
    interface ICalculatorPayload

[<Struct; AkkaSerializable(Manifest = "calculator-check-result-v1")>]
type CheckResult =
    | Checked of Result<Request, string> option
    interface ICalculatorPayload
