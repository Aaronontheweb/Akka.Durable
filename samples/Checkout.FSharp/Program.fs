module Checkout.Program

open System
open System.Threading
open System.Threading.Tasks
open Akka.Actor
open Akka.Durable
open Akka.Hosting
open Akka.Persistence.Hosting
open Microsoft.Extensions.DependencyInjection
open Microsoft.Extensions.Hosting
open Microsoft.Extensions.Logging

let demoGateway =
    { new PaymentWorkflow.IPaymentGateway with
        member _.Confirm(receipt, _, _) = Task.FromResult $"confirmed-{receipt}" }

let createHost (args: string[]) =
    let builder = Host.CreateApplicationBuilder(args)
    builder.Logging.SetMinimumLevel(LogLevel.Warning) |> ignore
    builder.Services.AddDurableEntities() |> ignore
    builder.Services.AddSingleton<PaymentWorkflow.IPaymentGateway>(demoGateway) |> ignore
    builder.Services.AddAkka("checkout", fun akka ->
        akka.ConfigureLoggers(fun loggers -> loggers.LogLevel <- Akka.Event.LogLevel.WarningLevel)
            .WithInMemoryJournal()
            .WithDurableEntityReminders(fun reminders -> reminders.WithInMemoryStorage() |> ignore)
            // F# does not turn a method name into a delegate argument, so wrap it in Func.
            .WithCustomSerializer(Func<_, _>(CheckoutSerializer.CreateSerializerDetails))
            .WithStepWorkflow(PaymentWorkflow.definition)
            .WithDurableEntity(Order.definition)
        |> ignore) |> ignore
    builder.Build()

let demo args = task {
    use host = createHost args
    do! host.StartAsync()
    use timeout = new CancellationTokenSource(TimeSpan.FromSeconds 30.)
    let ct = timeout.Token

    let system = host.Services.GetRequiredService<ActorSystem>()
    let order = Order.definition.Ref(system, EntityId "order-42")

    // 1. Place an order. The order starts a payment run and replies at once.
    let! reply = order.Ask({ Total = 99.95m }, ct)
    printfn $"order-42 is %A{reply}"

    // 2. The payment provider calls back. The order passes the receipt to its run.
    order.Tell(ReceivePayment { Receipt = "receipt-7" })

    // 3. The run confirms the payment and finishes. The order records the outcome.
    let! paid = order.WaitForStateAsync((fun state -> state.IsPaid), ct)
    printfn $"order-42 is %A{paid.State}"

    do! host.StopAsync()
}

[<EntryPoint>]
let main args =
    (demo args).GetAwaiter().GetResult()
    0
