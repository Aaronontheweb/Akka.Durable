// Hosted tests run the order and the payment workflow together, with a journal, a reminder store
// and a clock the test controls. Every message is serialized, as if it crossed the network.
namespace Checkout.Tests

open System
open System.Threading.Tasks
open Akka.Durable
open Akka.Durable.TestKit
open Akka.Reminders
open Akka.Reminders.Storage
open Microsoft.Extensions.DependencyInjection
open Checkout
open Xunit

type HostedTests(output: ITestOutputHelper) =
    inherit DurableStepWorkflowTestKit(output)

    let reminders = InMemoryReminderStorage()

    let approvingGateway =
        { new PaymentWorkflow.IPaymentGateway with
            member _.Confirm(receipt, _, _) = Task.FromResult $"confirmed-{receipt}" }

    override _.VerifyMessageSerialization = true

    override _.CreateReminderStorage(_) = reminders

    override _.ConfigureTestServices(context, services) =
        base.ConfigureTestServices(context, services)
        services.AddSingleton<PaymentWorkflow.IPaymentGateway>(approvingGateway) |> ignore

    override _.ConfigureEntities(builder, _) =
        builder.WithCustomSerializer(Func<_, _>(CheckoutSerializer.CreateSerializerDetails))
            .WithStepWorkflow(PaymentWorkflow.definition)
            .WithDurableEntity(Order.definition)
        |> ignore

    // F# closures cannot call protected members, so task { } calls DeliverReminder through this.
    member private this.Deliver(reminder) = this.DeliverReminder(reminder)

    [<Fact>]
    member this.``a paid order records the confirmation``() =
        let ct = this.AskCancellation()
        let order = Order.definition.Ref(this.Sys, EntityId "order-42")
        task {
            let! _ = order.Ask({ Total = 99.95m }, ct)
            order.Tell(ReceivePayment { Receipt = "receipt-7" })

            let! paid = order.WaitForStateAsync((fun state -> state.IsPaid), ct)
            Assert.Equal(Paid "confirmed-receipt-7", paid.State)
        }

    [<Fact>]
    member this.``an unpaid order expires when the wait ends``() =
        let ct = this.AskCancellation()
        let order = Order.definition.Ref(this.Sys, EntityId "order-43")
        let payment = PaymentWorkflow.definition.Ref(this.Sys, WorkflowId "order-43")
        let paymentWait = ReminderEntity(PaymentWorkflow.definition.Name.Value, "order-43")
        task {
            let! _ = order.Ask({ Total = 99.95m }, ct)
            let! _ =
                payment.WaitForStatusAsync(
                    (fun status -> status.State <> WorkflowRunState.NotStarted), ct)

            // The hour-long wait is a row in the reminder store. Deliver it now instead of waiting.
            let! waits = reminders.GetRemindersForEntityAsync(paymentWait, ct = ct)
            this.Deliver(Assert.Single waits)

            let! _ = order.WaitForStateAsync((fun state -> state.IsExpired), ct)
            ()
        }
