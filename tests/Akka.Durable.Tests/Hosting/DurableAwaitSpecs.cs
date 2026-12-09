using System.Collections.Concurrent;
using Akka.Actor;
using Akka.Durable.TestKit;
using Akka.Hosting;
using Akka.Persistence.Journal;
using Akka.Persistence.Hosting;
using Akka.Persistence.Sql.Hosting;
using Akka.Reminders;
using Akka.Serialization;
using Akka.Serialization.V2;
using LinqToDB;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using AwaitDecision = Akka.Durable.Decision<Akka.Durable.Tests.Hosting.AwaitEntityCommand, Akka.Durable.Tests.Hosting.AwaitEntityEvent>;
using AwaitDecisionContext = Akka.Durable.DecisionContext<Akka.Durable.Tests.Hosting.AwaitEntityState, Akka.Durable.Tests.Hosting.AwaitEntityCommand, Akka.Durable.Tests.Hosting.AwaitEntityEvent>;

namespace Akka.Durable.Tests.Hosting;

public sealed partial class DurableAwaitSpecs : IDisposable
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), $"durable-await-{Guid.NewGuid():N}.db");
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private static readonly WorkflowId Id = new("invoice-17");

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_answered_call_removes_its_recovery_wake_while_the_next_wait_keeps_its_deadline(bool refuseRemoval)
    {
        var reminders = new SwitchableReminderStorage { RefuseRemovalOf = refuseRemoval ? "durable-run-1" : null };
        var price = new AwaitPriceService(Task.FromResult(17));
        using var host = await Host(AwaitCallThenDeadline.Definition, price, reminders: reminders);
        var system = SystemOf(host);
        var run = AwaitCallThenDeadline.Definition.Ref(system, Id);
        var client = system.ReminderClient().CreateClient(AwaitCallThenDeadline.Definition.Name.Value, Id.Value);
        await run.Start(new AwaitInvoice(Id.Value), Ct);
        var waiting = (await run.WaitForStatusAsync(s => s.Operation?.Kind == "WaitUntil" && s.NextWake.HasValue, Ct)).State;
        var stored = (await client.ListRemindersAsync(Ct)).Reminders;
        var deadline = Assert.Single(stored, wake => wake.Key.Name == "durable-run-3");
        deadline.IsWakeFor(waiting.NextWake!.Value);

        if (refuseRemoval)
        {
            Assert.Equal(1, reminders.FailedRemovals);
            Assert.Equal(2, stored.Count);
            var leftover = Assert.Single(stored, wake => wake.Key.Name == "durable-run-1");
            leftover.Deliver(system);
            var afterWake = await run.GetStatusAsync(Ct);
            Assert.Equal(waiting.NextWake, afterWake.NextWake);
            Assert.Equal(waiting.History.AsEnumerable(), afterWake.History);
            Assert.Equal(2, reminders.Writes(Id.Value));
        }
        else Assert.Single(stored);

        Assert.Single(price.Deliveries);
        await run.Signal(new AwaitVoid("paid", "billing"), "paid", Ct);
        Assert.Equal("17", await run.WaitForOutcome(Ct));
        var remaining = (await client.ListRemindersAsync(Ct)).Reminders;
        if (refuseRemoval) Assert.Equal("durable-run-1", Assert.Single(remaining).Key.Name);
        else Assert.Empty(remaining);
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task A_restart_redelivers_an_unanswered_call_and_preserves_a_signal_that_arrived_during_it()
    {
        var blocked = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = new AwaitPriceService(blocked.Task);
        using (var host = await Host(AwaitPriceV1.Definition, first))
        {
            var run = Ref(host);
            Assert.IsType<Started>((await run.Start(new AwaitInvoice("invoice-17"), Ct)).Value);
            await first.Called.Task.WaitAsync(Ct);
            Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new AwaitVoid("duplicate invoice", "billing"), "void", Ct));
            Assert.Empty((await run.GetStatusAsync(Ct)).History);
            await host.StopAsync(Ct);
        }

        var second = new AwaitPriceService(Task.FromResult(18));
        using (var host = await Host(AwaitPriceV1.Definition, second))
        {
            var run = Ref(host);
            var finished = await Until(run, WorkflowRunState.Finished);
            Assert.Equal("18/duplicate invoice/billing", finished.Outcome);
            Assert.Equal(["void"], finished.ConsumedSignals);
            Assert.Equal(2, finished.History.Length);
            Assert.Equal(Assert.Single(first.Deliveries), Assert.Single(second.Deliveries));
            Assert.Equal(WorkflowSignalStatus.Duplicate, await run.Signal(new AwaitVoid("duplicate invoice", "billing"), "void", Ct));
            Assert.Equal(WorkflowSignalStatus.Closed, await run.Signal(new AwaitVoid("too late", "billing"), "late", Ct));
            Assert.Equal(finished.History, (await run.GetStatusAsync(Ct)).History.AsEnumerable());
            await host.StopAsync(Ct);
        }

        var third = new AwaitPriceService(Task.FromResult(999));
        using var last = await Host(AwaitPriceV1.Definition, third);
        Assert.Equal("18/duplicate invoice/billing", (await Ref(last).GetStatusAsync(Ct)).Outcome);
        Assert.Empty(third.Deliveries);
        blocked.SetResult(999);
        await last.StopAsync(Ct);
    }

    [Fact]
    public async Task A_restarted_run_parks_before_giving_a_same_position_call_the_old_answer()
    {
        var first = new AwaitPriceService(Task.FromResult(17));
        using (var host = await Host(AwaitPriceV1.Definition, first))
        {
            var run = Ref(host);
            await run.Start(new AwaitInvoice("invoice-17"), Ct);
            await Until(run, WorkflowRunState.Running, step: 2);
            await host.StopAsync(Ct);
        }

        var second = new AwaitPriceService(Task.FromResult(19));
        using var next = await Host(AwaitPriceV2.Definition, second);
        var parked = await Until(Ref(next), WorkflowRunState.Parked);
        Assert.Contains("step 1", parked.Error);
        Assert.Contains($"{typeof(IAwaitPrice).FullName}.Read ", parked.Error);
        Assert.Contains($"{typeof(IAwaitPrice).FullName}.ReadUpdated ", parked.Error);
        Assert.Contains("price.Read(input.Id, Durable.Delivery, Durable.Token)", parked.Error);
        Assert.Contains("price.ReadUpdated(input.Id + \"-v2\", Durable.Delivery, Durable.Token)", parked.Error);
        Assert.Equal(17, Assert.Single(parked.History).ReadAnswer());
        Assert.Single(first.Deliveries);
        Assert.Empty(second.Deliveries);
        await next.StopAsync(Ct);
    }

    [Fact]
    public async Task A_wrong_protocol_signal_is_refused_and_never_enters_the_recovered_inbox()
    {
        using (var host = await Host(AwaitPriceV1.Definition, new AwaitPriceService(Task.FromResult(17))))
        {
            await Ref(host).Start(new AwaitInvoice("invoice-17"), Ct);
            var route = WorkTargetRoute.Get(host.Services.GetRequiredService<ActorSystem>(), true, AwaitPriceV1.Definition.Name.Value);
            await Assert.ThrowsAsync<ArgumentException>(() => route.Ask(Id.Value,
                new RunSignal("void", WorkValues.Encode(42)!), null, Ct));
            await host.StopAsync(Ct);
        }

        using var recovered = await Host(AwaitPriceV1.Definition, new AwaitPriceService(Task.FromResult(17)));
        var run = Ref(recovered);
        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new AwaitVoid("valid", "operator"), "void", Ct));
        Assert.Equal("17/valid/operator", (await Until(run, WorkflowRunState.Finished)).Outcome);
        await recovered.StopAsync(Ct);
    }

    [Fact]
    public async Task The_first_suspending_foreign_await_names_the_replacement()
    {
        using var host = await Host(AwaitForeign.Definition, new AwaitPriceService(Task.FromResult(17)));
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            AwaitForeign.Definition.Ref(host.Services.GetRequiredService<ActorSystem>(), Id).Start(new AwaitInvoice("invoice-17"), Ct));
        Assert.Contains("cannot await", failure.Message);
        Assert.Contains("ctx.Call", failure.Message);
        Assert.Contains("ctx.Wait(until:)", failure.Message);
        await host.StopAsync(Ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_old_input_keeps_its_path_and_a_read_adapter_can_update_the_step_answer(bool adapt)
    {
        await JournalFixture.CaptureAsync(_path, async (database, ct) =>
        {
            var writer = new AwaitPriceService(Task.FromResult(17));
            using var host = await Host(AwaitPriceV1.Definition, writer, database: database);
            await Ref(host).Start(new AwaitInvoice("invoice-17"), ct);
            await Until(Ref(host), WorkflowRunState.Running, step: 2);
            Assert.Single(writer.Deliveries);
            await host.StopAsync(ct);
        }, Ct);

        await JournalFixture.RecoverAsync(_path, async (database, ct) =>
        {
            var reader = new AwaitPriceService(Task.FromResult(99));
            using var host = await Host(AwaitPriceVersioned.Definition, reader, database: database, adapt: adapt);
            var run = Ref(host);
            await run.Signal(new AwaitVoid("old invoice", "billing"), "old", ct);
            Assert.Equal(adapt ? "117/old invoice/billing" : "17/old invoice/billing",
                (await Until(run, WorkflowRunState.Finished)).Outcome);
            Assert.Empty(reader.Deliveries);

            var next = AwaitPriceVersioned.Definition.Ref(SystemOf(host), new WorkflowId("new"));
            await next.Start(new AwaitInvoice("invoice-17", Version: 2), ct);
            await next.Signal(new AwaitVoid("new invoice", "billing"), "new", ct);
            Assert.Equal("99/new invoice/billing", (await Until(next, WorkflowRunState.Finished)).Outcome);
            Assert.Equal("invoice-17-v2", Assert.Single(reader.Requests));
            await host.StopAsync(ct);
        }, Ct);
    }

    [Fact]
    public async Task A_refused_deadline_nacks_start_and_leaves_no_timer_record()
    {
        var reminders = new SwitchableReminderStorage { Failing = true };
        using var host = await Host(AwaitDeadline.Definition, new AwaitPriceService(Task.FromResult(17)), reminders: reminders);
        var run = AwaitDeadline.Definition.Ref(SystemOf(host), Id);
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => run.Start(new AwaitInvoice("invoice-17"), Ct));
        Assert.Contains("reminder", error.Message, StringComparison.OrdinalIgnoreCase);
        var status = await Until(run, WorkflowRunState.Parked);
        Assert.Equal("WaitUntil", status.Operation?.Kind);
        Assert.Equal("Now", Assert.Single(status.History).Key.Kind);
        Assert.Null(status.NextWake);
        Assert.True(reminders.FailedWrites > 0);
        Assert.Equal(0, reminders.Writes(Id.Value));
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task An_exhausted_call_journals_give_up_and_does_not_call_again_after_restart()
    {
        var failing = new AwaitPriceService(Task.FromException<int>(new InvalidOperationException("provider unavailable")));
        using (var host = await Host(AwaitPaymentFailure.Definition, failing))
        {
            var run = AwaitPaymentFailure.Definition.Ref(SystemOf(host), Id);
            await run.Start(new AwaitInvoice("invoice-17"), Ct);
            var finished = await Until(run, WorkflowRunState.Finished);
            Assert.Equal("-1", finished.Outcome);
            Assert.Equal(WorkflowAnswerKind.GaveUp, Assert.Single(finished.History).AnswerKind);
            Assert.Single(failing.Deliveries);
            await host.StopAsync(Ct);
        }

        var recovered = new AwaitPriceService(Task.FromResult(5));
        using var next = await Host(AwaitPaymentFailure.Definition, recovered);
        Assert.Equal("-1", (await AwaitPaymentFailure.Definition.Ref(SystemOf(next), Id).GetStatusAsync(Ct)).Outcome);
        Assert.Empty(recovered.Deliveries);
        await next.StopAsync(Ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_child_outcome_is_retried_after_a_host_restart_and_settled_against_the_same_child(bool cancel)
    {
        var price = new AwaitPriceService(Task.FromResult(17));
        using (var host = await Host(AwaitParent.Definition, price, more: builder => builder.WithDurableWorkflow(AwaitChild.Definition)))
        {
            var parent = AwaitParent.Definition.Ref(SystemOf(host), Id);
            await parent.Start(new AwaitInvoice("invoice-17"), Ct);
            await Until(parent, WorkflowRunState.Running, step: 3);
            if (cancel)
            {
                await parent.Signal(new AwaitVoid("user closed", "operator"), "cancel", Ct);
                Assert.Equal("user closed/operator", (await Until(parent, WorkflowRunState.Finished)).Outcome);
            }
            await host.StopAsync(Ct);
        }

        var childId = new WorkflowId(ChildAddress.IdFor(AwaitParent.Definition.Name.Value, Id.Value, 1));
        using (var host = await Host(AwaitParent.Definition, price, hostMain: false,
                   more: builder => builder.WithDurableWorkflow(AwaitChild.Definition)))
        {
            // The child finishes while the parent route cannot be reached. Its finish commits before delivery.
            var child = AwaitChild.Definition.Ref(SystemOf(host), childId);
            Assert.Equal(WorkflowRunState.Running, (await child.GetStatusAsync(Ct)).State);
            await child.Signal(new AwaitVoid("child completed", "provider"), "complete", Ct);
            var finished = await Until(child, WorkflowRunState.Finished);
            Assert.IsType<AwaitChildDone>(finished.Outcome.Value);
            Assert.NotNull(finished.NextWake);
            await host.StopAsync(Ct);
        }

        using var reader = await Host(AwaitParent.Definition, price, more: builder => builder.WithDurableWorkflow(AwaitChild.Definition));
        var recovered = AwaitChild.Definition.Ref(SystemOf(reader), childId);
        Assert.Equal(WorkflowRunState.Finished, (await recovered.GetStatusAsync(Ct)).State);
        var parentResult = await Until(AwaitParent.Definition.Ref(SystemOf(reader), Id), WorkflowRunState.Finished);
        Assert.Equal(cancel ? "user closed/operator" : "child completed/provider", parentResult.Outcome);
        Assert.Equal(cancel ? WorkflowAnswerKind.Signal : WorkflowAnswerKind.Child, parentResult.History[^1].AnswerKind);
        await Until(recovered, WorkflowRunState.Finished, until: status => status.NextWake is null);
        await reader.StopAsync(Ct);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("durable-run-3")]
    [InlineData("durable-run-0")]
    public async Task A_child_outcome_settles_the_parents_deadline_and_the_childs_delivery_wake(string? refusedKey)
    {
        var reminders = new SwitchableReminderStorage { RefuseRemovalOf = refusedKey };
        using var host = await Host(AwaitParent.Definition, new AwaitPriceService(Task.FromResult(17)), reminders: reminders,
            more: builder => builder.WithDurableWorkflow(AwaitChild.Definition));
        var system = SystemOf(host);
        var parent = AwaitParent.Definition.Ref(system, Id);
        var childId = new WorkflowId(ChildAddress.IdFor(AwaitParent.Definition.Name.Value, Id.Value, 1));
        var child = AwaitChild.Definition.Ref(system, childId);
        var parentReminders = system.ReminderClient().CreateClient(AwaitParent.Definition.Name.Value, Id.Value);
        var childReminders = system.ReminderClient().CreateClient(AwaitChild.Definition.Name.Value, childId.Value);

        await parent.Start(new AwaitInvoice(Id.Value), Ct);
        await parent.WaitForStatusAsync(s => s.Operation?.Kind == "WaitChildUntil" && s.NextWake.HasValue, Ct);
        Assert.Equal("durable-run-3", Assert.Single((await parentReminders.ListRemindersAsync(Ct)).Reminders).Key.Name);
        await child.Signal(new AwaitVoid("completed", "provider"), "completed", Ct);
        Assert.Equal("completed/provider", await parent.WaitForOutcome(Ct));
        await Until(child, WorkflowRunState.Finished, until: status => status.NextWake is null);

        var remaining = (await parentReminders.ListRemindersAsync(Ct)).Reminders
            .Concat((await childReminders.ListRemindersAsync(Ct)).Reminders);
        if (refusedKey is null) Assert.Empty(remaining);
        else
        {
            Assert.Equal(1, reminders.FailedRemovals);
            var leftover = Assert.Single(remaining);
            Assert.Equal(refusedKey, leftover.Key.Name);
            leftover.Deliver(system);
        }

        Assert.Equal(WorkflowAnswerKind.Child, (await parent.GetStatusAsync(Ct)).History[^1].AnswerKind);
        Assert.Null((await child.GetStatusAsync(Ct)).NextWake);
        Assert.Equal(2, reminders.Writes(Id.Value));
        Assert.Equal(1, reminders.Writes(childId.Value));
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task Two_children_run_together_and_the_join_returns_outcomes_in_handle_order()
    {
        using var host = await Host(AwaitFanOut.Definition, new AwaitPriceService(Task.FromResult(17)),
            more: builder => builder.WithDurableWorkflow(AwaitChild.Definition));
        var run = AwaitFanOut.Definition.Ref(SystemOf(host), Id);
        await run.Start(new AwaitInvoice("invoice-17"), Ct);
        await Until(run, WorkflowRunState.Running, step: 3);

        var firstId = new WorkflowId(ChildAddress.IdFor(AwaitFanOut.Definition.Name.Value, Id.Value, 1));
        var secondId = new WorkflowId(ChildAddress.IdFor(AwaitFanOut.Definition.Name.Value, Id.Value, 2));
        var first = AwaitChild.Definition.Ref(SystemOf(host), firstId);
        var second = AwaitChild.Definition.Ref(SystemOf(host), secondId);
        Assert.Equal(WorkflowRunState.Running, (await first.GetStatusAsync(Ct)).State);
        Assert.Equal(WorkflowRunState.Running, (await second.GetStatusAsync(Ct)).State);
        await second.Signal(new AwaitVoid("second", "billing"), "second", Ct);
        await Until(second, WorkflowRunState.Finished);
        await first.Signal(new AwaitVoid("first", "billing"), "first", Ct);

        var result = await Until(run, WorkflowRunState.Finished);
        Assert.Equal("first/billing,second/billing", result.Outcome);
        Assert.Equal([firstId.Value, secondId.Value], result.History[^1].Children);
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task Moving_a_child_start_to_a_different_step_parks_the_parent()
    {
        var price = new AwaitPriceService(Task.FromResult(17));
        using (var writer = await Host(AwaitParent.Definition, price, more: builder => builder.WithDurableWorkflow(AwaitChild.Definition)))
        {
            var run = AwaitParent.Definition.Ref(SystemOf(writer), Id);
            await run.Start(new AwaitInvoice("invoice-17"), Ct);
            await Until(run, WorkflowRunState.Running, step: 3);
            await writer.StopAsync(Ct);
        }
        using var reader = await Host(AwaitMovedChild.Definition, price, more: builder => builder.WithDurableWorkflow(AwaitChild.Definition));
        var parked = await Until(AwaitMovedChild.Definition.Ref(SystemOf(reader), Id), WorkflowRunState.Parked);
        Assert.Equal(1, parked.Step);
        Assert.Contains("Kind = Start", parked.Error);
        Assert.Contains("Kind = Now", parked.Error);
        await reader.StopAsync(Ct);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_first_of_child_or_signal_wins_and_the_other_can_answer_the_next_step(bool signalFirst)
    {
        using var host = await Host(AwaitRace.Definition, new AwaitPriceService(Task.FromResult(17)),
            more: builder => builder.WithDurableWorkflow(AwaitChild.Definition));
        var run = AwaitRace.Definition.Ref(SystemOf(host), Id);
        var child = AwaitChild.Definition.Ref(SystemOf(host), new WorkflowId(ChildAddress.IdFor(AwaitRace.Definition.Name.Value, Id.Value, 1)));
        await run.Start(new AwaitInvoice("invoice-17"), Ct);
        await Until(run, WorkflowRunState.Running, step: 3);

        async Task SignalParent() => await run.Signal(new AwaitVoid("parent", "billing"), "parent", Ct);
        async Task SignalChild() => await child.Signal(new AwaitVoid("child", "billing"), "child", Ct);

        await (signalFirst ? SignalParent() : SignalChild());
        var intermediate = await Until(run, WorkflowRunState.Running, step: 4);
        Assert.Equal(signalFirst ? WorkflowAnswerKind.Signal : WorkflowAnswerKind.Child, intermediate.History[^1].AnswerKind);
        await (signalFirst ? SignalChild() : SignalParent());
        var result = await Until(run, WorkflowRunState.Finished);
        Assert.Equal(signalFirst ? "parent/child/billing" : "child/billing/parent", result.Outcome);
        Assert.Equal(signalFirst ? WorkflowAnswerKind.Child : WorkflowAnswerKind.Signal, result.History[^1].AnswerKind);
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task A_deadline_is_delivered_by_the_reminder_store_and_only_the_answer_enters_history()
    {
        var reminders = new SwitchableReminderStorage();
        using var host = await Host(AwaitShortDeadline.Definition, new AwaitPriceService(Task.FromResult(17)), reminders: reminders);
        var run = AwaitShortDeadline.Definition.Ref(SystemOf(host), Id);
        await run.Start(new AwaitInvoice("invoice-17"), Ct);
        var finished = await Until(run, WorkflowRunState.Finished);
        Assert.Equal("deadline", finished.Outcome);
        Assert.Equal(1, reminders.Writes(Id.Value));
        Assert.True(reminders.Deliveries(Id.Value) >= 1);
        Assert.Equal(2, finished.History.Length);
        var clock = Assert.IsType<DateTimeOffset>(finished.History[0].ReadAnswer());
        Assert.Equal(WorkflowAnswerKind.Deadline, finished.History[1].AnswerKind);
        Assert.Equal(clock.AddSeconds(2), finished.History[1].At);
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task An_entity_start_receives_the_outcome_after_the_workflow_asks_the_entity()
    {
        using var host = await Host(AwaitEntityFlow.Definition, new AwaitPriceService(Task.FromResult(17)),
            more: builder => builder.WithDurableEntity(AwaitEntity.Definition));
        var entity = EntityOf(host);
        var accepted = await entity.Ask(new AwaitIssue(false), Ct);
        Assert.Equal("accepted", accepted.Value);
        var finished = await entity.WaitForStateAsync(state => state.Outcome is not null, Ct);
        Assert.Equal("entity replied", finished.State.Outcome);
        Assert.Single(finished.State.Requests);
        var run = AwaitEntityFlow.Definition.Ref(SystemOf(host), Id);
        Assert.Equal("entity replied", (await run.GetStatusAsync(Ct)).Outcome);
        Assert.Empty(await entity.GetPendingWorkAsync(Ct));
        await host.StopAsync(Ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_missing_workflow_registration_or_dependency_fails_before_the_entity_replies(bool hostWorkflow)
    {
        using var host = await Host(AwaitPriceV1.Definition, new AwaitPriceService(Task.FromResult(17)), registerPrice: false,
            hostMain: hostWorkflow, more: builder => builder.WithDurableEntity(AwaitEntity.Definition));
        var entity = EntityOf(host);
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => entity.Ask(new AwaitIssue(true), Ct));
        Assert.Contains(hostWorkflow ? nameof(IAwaitPrice) : "WithDurableWorkflow", error.Message);
        var snapshot = await entity.GetStateAsync(Ct);
        Assert.False(snapshot.State.Issued);
        Assert.Equal(0, snapshot.SequenceNr);
        Assert.Empty(await entity.GetPendingWorkAsync(Ct));
        await host.StopAsync(Ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_signal_continuation_can_acknowledge_an_absent_run_and_order_the_next_entity_command(bool started)
    {
        using var host = await Host(AwaitDeadline.Definition, new AwaitPriceService(Task.FromResult(17)),
            more: builder => builder.WithDurableEntity(AwaitEntity.Definition));
        var run = AwaitDeadline.Definition.Ref(SystemOf(host), Id);
        if (started) await run.Start(new AwaitInvoice(Id.Value), Ct);
        var entity = EntityOf(host);
        await entity.Ask(new AwaitStop("voided", "invoice-service"), Ct);
        var result = await entity.WaitForStateAsync(state => state.StopCount > 0, Ct);
        Assert.Equal(started ? WorkflowSignalStatus.Accepted : WorkflowSignalStatus.NotStarted, result.State.SignalStatus);
        Assert.Equal(1, result.State.StopCount);
        var status = await run.GetStatusAsync(Ct);
        if (started) Assert.Equal("voided", status.Outcome);
        else Assert.Equal(WorkflowRunState.NotStarted, status.State);
        await host.StopAsync(Ct);
    }

    private async Task<IHost> Host(WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> definition, AwaitPriceService price,
        string? database = null, bool adapt = false, SwitchableReminderStorage? reminders = null,
        Action<AkkaConfigurationBuilder>? more = null, bool hostMain = true, bool registerPrice = true,
        bool adaptChargeKey = false, Action<IServiceCollection>? configure = null, bool legacyPinnedKey = false)
    {
        var host = new HostBuilder().ConfigureServices(services =>
        {
            services.AddDurableEntities();
            if (registerPrice) services.AddSingleton<IAwaitPrice>(price);
            services.AddSingleton<IInvoiceCharges>(price);
            configure?.Invoke(services);
            services.AddAkka("await-workflows", builder =>
            {
                builder.WithSqlPersistence(connectionString: $"Data Source={database ?? _path}", providerName: ProviderName.SQLiteMS,
                        journalBuilder: journal =>
                        {
                            if (adapt) journal.AddReadEventAdapter<RewritePrice>("update-price", [typeof(StoredWorkflowStep)]);
                            if (adaptChargeKey) journal.AddReadEventAdapter<RenameChargeKey>("rename-charge", [typeof(StoredWorkflowStep)]);
                            if (legacyPinnedKey) journal.AddWriteEventAdapter<LegacyPinnedChargeKey>("legacy-pin", [typeof(StoredWorkflowStep)]);
                        })
                    .WithLocalReminders(config =>
                    {
                        config.WithResolver(system => new DurableEntityReminderResolver(system));
                        if (reminders is not null) config.WithStorage(_ => reminders);
                    })
                    .WithCustomSerializer(AwaitInvoiceSerializer.CreateSerializerDetails);
                if (hostMain) builder.WithDurableWorkflow(definition);
                more?.Invoke(builder);
            });
        }).Build();
        await host.StartAsync(Ct);
        return host;
    }

    private static WorkflowRunRef<AwaitInvoice, AwaitInvoiceSignal, string> Ref(IHost host) =>
        AwaitPriceV1.Definition.Ref(SystemOf(host), Id);

    private static ActorSystem SystemOf(IHost host) => host.Services.GetRequiredService<ActorSystem>();

    private static IDurableEntityRef<AwaitEntityCommand, AwaitEntityState, AwaitEntityEvent> EntityOf(IHost host) =>
        host.Services.GetRequiredService<IDurableEntityRefs<AwaitEntityCommand, AwaitEntityState, AwaitEntityEvent>>()
            .Get(new EntityId(Id.Value));

    private static async Task<WorkflowRunStatus<TOutcome>> Until<TOutcome>(WorkflowRunRef<AwaitInvoice, AwaitInvoiceSignal, TOutcome> run,
        WorkflowRunState state, int? step = null, Func<WorkflowRunStatus<TOutcome>, bool>? until = null)
        where TOutcome : notnull
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (true)
        {
            var status = await run.GetStatusAsync(Ct);
            if (status.State == state && (step is null || status.Step == step) && (until is null || until(status))) return status;
            Assert.True(DateTime.UtcNow < deadline, $"Expected {state} at step {step}. Last status: {status}");
            // Poll the actual status with a bounded timeout. No timing assumption about progress.
            // slopwatch-ignore: SW004 Polling backs off until the observed journal status reaches the expected state.
            await Task.Delay(TimeSpan.FromMilliseconds(15), Ct);
        }
    }

    public void Dispose()
    {
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
        if (File.Exists(_path)) File.Delete(_path);
    }

    public sealed class RewritePrice : IReadEventAdapter
    {
        public IEventSequence FromJournal(object evt, string manifest) => EventSequence.Single(
            evt is StoredWorkflowStep { Key.Kind: "Call" } step ? step.WithAnswer((int)step.ReadAnswer()! + 100) : evt);
    }
}

public interface IAwaitInvoiceProtocol;

[AkkaSerializer<IAwaitInvoiceProtocol>("await-invoice", 22941)]
internal sealed partial class AwaitInvoiceSerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}

[AkkaSerializable(Manifest = "await-invoice-input-v1")]
public sealed record AwaitInvoice([property: AkkaField(0)] string Id, [property: AkkaField(1)] int Version = 0,
    [property: AkkaField(2)] DateTimeOffset ReviewAt = default) : IAwaitInvoiceProtocol;

[AkkaSerializable(Manifest = "await-invoice-void-v1")]
public sealed record AwaitVoid([property: AkkaField(0)] string Reason, [property: AkkaField(1)] string By) : IAwaitInvoiceProtocol;

[AkkaSerializable(Manifest = "await-invoice-signal-v1")]
public readonly union AwaitInvoiceSignal(AwaitVoid) : IAwaitInvoiceProtocol;

public interface IAwaitPrice
{
    Task<int> Read(string id, WorkDelivery delivery, CancellationToken token);
    Task<int> ReadUpdated(string id, WorkDelivery delivery, CancellationToken token);
}

internal sealed class AwaitPriceService(Task<int> answer) : IAwaitPrice, IInvoiceCharges
{
    public ConcurrentQueue<WorkDelivery> Deliveries { get; } = new();
    public ConcurrentQueue<string> Requests { get; } = new();
    public TaskCompletionSource Called { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public Func<string, Task<int>> Answer { get; init; } = _ => answer;

    public Task<int> StartCharge(string invoice, WorkDelivery delivery, CancellationToken token) => Read(invoice, delivery, token);
    public Task<int> StartChargeV2(string invoice, WorkDelivery delivery, CancellationToken token) => Read(invoice, delivery, token);
    public Task<int> StartPinnedCharge(string invoice, WorkDelivery delivery, CancellationToken token) => Read(invoice, delivery, token);

    public async Task<string> StartCharge(string invoice, bool asText, WorkDelivery delivery, CancellationToken token) =>
        (await Read(invoice, delivery, token)).ToString(System.Globalization.CultureInfo.InvariantCulture);

    public Task<int> ReadUpdated(string id, WorkDelivery delivery, CancellationToken token) => Read(id, delivery, token);

    public Task<int> Read(string id, WorkDelivery delivery, CancellationToken token)
    {
        Deliveries.Enqueue(delivery);
        Requests.Enqueue(id);
        Called.TrySetResult();
        return Answer(id).WaitAsync(token);
    }
}

public sealed class AwaitPriceV1(IAwaitPrice price) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<AwaitPriceV1>("invoice-price");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var amount = await ctx.Call(() => price.Read(input.Id, Durable.Delivery, Durable.Token));
        return (await ctx.Wait()) switch
        {
            AwaitVoid closed => $"{amount}/{closed.Reason}/{closed.By}",
        };
    }
}

public sealed class AwaitPriceV2(IAwaitPrice price) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<AwaitPriceV2>("invoice-price");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var amount = await ctx.Call(() => price.ReadUpdated(input.Id + "-v2", Durable.Delivery, Durable.Token));
        return (await ctx.Wait()) switch
        {
            AwaitVoid closed => $"{amount}/{closed.Reason}/{closed.By}",
        };
    }
}

public sealed class AwaitForeign : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<AwaitForeign>("invoice-foreign");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var never = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await never.Task.ConfigureAwait(false);
        return input.Id;
    }
}

public sealed class AwaitPriceVersioned(IAwaitPrice price) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<AwaitPriceVersioned>("invoice-price");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var amount = input.Version >= 2
            ? await ctx.Call(() => price.Read(input.Id + "-v2", Durable.Delivery, Durable.Token))
            : await ctx.Call(() => price.Read(input.Id, Durable.Delivery, Durable.Token));
        return (await ctx.Wait()) switch
        {
            AwaitVoid closed => $"{amount}/{closed.Reason}/{closed.By}",
        };
    }
}

public sealed class AwaitDeadline : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<AwaitDeadline>("invoice-deadline");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx) =>
        (await ctx.Wait(until: ctx.Now.AddMinutes(5))) switch
        {
            WorkflowSignal<AwaitInvoiceSignal> notice => ((AwaitVoid)notice.Signal.Value).Reason,
            WorkflowDeadline => input.Id,
        };
}

public sealed class AwaitCallThenDeadline(IAwaitPrice price) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<AwaitCallThenDeadline>("invoice-call-deadline");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var amount = await ctx.Call(() => price.Read(input.Id, Durable.Delivery, Durable.Token));
        await ctx.Wait(until: ctx.Now.AddDays(1));
        return amount.ToString(System.Globalization.CultureInfo.InvariantCulture);
    }
}

public sealed class AwaitPaymentFailure(IAwaitPrice price) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<AwaitPaymentFailure>("invoice-failure");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var amount = await ctx.Call(() => price.Read(input.Id, Durable.Delivery, Durable.Token), Retry.Once, gaveUp: _ => -1)
            .Describe("Read the price before collection");
        return amount.ToString(System.Globalization.CultureInfo.InvariantCulture);
    }
}

[AkkaSerializable(Manifest = "await-invoice-child-done-v1")]
public sealed record AwaitChildDone([property: AkkaField(0)] string Details) : IAwaitInvoiceProtocol;

[AkkaSerializable(Manifest = "await-invoice-child-outcome-v1")]
public readonly union AwaitChildResult(AwaitChildDone) : IAwaitInvoiceProtocol;

public sealed class AwaitChild : Workflow<AwaitInvoice, AwaitInvoiceSignal, AwaitChildResult>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, AwaitChildResult> Definition = Define<AwaitChild>("invoice-child");

    protected override async Durable<AwaitChildResult> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx) =>
        (await ctx.Wait()) switch
        {
            AwaitVoid closed => new AwaitChildDone($"{closed.Reason}/{closed.By}"),
        };
}

public sealed class AwaitParent : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<AwaitParent>("invoice-parent");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var child = ctx.Start(AwaitChild.Definition, input);
        return (await ctx.Wait(child, until: ctx.Now.AddMinutes(5))) switch
        {
            WorkflowChildOutcome<AwaitChildResult> childOutcome => childOutcome.Outcome switch
            {
                AwaitChildDone done => done.Details,
            },
            WorkflowSignal<AwaitInvoiceSignal> signal => signal.Signal switch
            {
                AwaitVoid closed => $"{closed.Reason}/{closed.By}",
            },
            WorkflowDeadline => "deadline",
        };
    }
}

public sealed class AwaitFanOut : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<AwaitFanOut>("invoice-children");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var first = ctx.Start(AwaitChild.Definition, input);
        var second = ctx.Start(AwaitChild.Definition, input);
        var outcomes = await ctx.WhenAll(first, second);
        return string.Join(",", outcomes.Select(outcome => outcome switch { AwaitChildDone done => done.Details }));
    }
}

public sealed class AwaitMovedChild : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<AwaitMovedChild>("invoice-parent");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var deadline = ctx.Now.AddMinutes(5);
        var child = ctx.Start(AwaitChild.Definition, input);
        return (await ctx.Wait(child, until: deadline)) switch
        {
            WorkflowChildOutcome<AwaitChildResult> result => result.Outcome switch { AwaitChildDone done => done.Details },
            WorkflowSignal<AwaitInvoiceSignal> signal => signal.Signal switch { AwaitVoid closed => closed.Reason },
            WorkflowDeadline => "deadline",
        };
    }
}

public sealed class AwaitEntityFlow : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<AwaitEntityFlow>("invoice-entity-flow");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var reply = await ctx.Entity(AwaitEntity.Definition.At(new EntityId(input.Id))).Ask(new AwaitRead(ctx.StepId));
        return reply.Value;
    }
}

public sealed class AwaitRace : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<AwaitRace>("invoice-race");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var handle = ctx.Start(AwaitChild.Definition, input);
        var first = await ctx.Wait(handle, until: ctx.Now.AddMinutes(5));
        return first switch
        {
            WorkflowSignal<AwaitInvoiceSignal> signal => $"{Reason(signal.Signal)}/{Details(await handle)}",
            WorkflowChildOutcome<AwaitChildResult> outcome => $"{Details(outcome.Outcome)}/{Reason(await ctx.Wait())}",
            WorkflowDeadline => "deadline",
        };
    }

    private static string Reason(AwaitInvoiceSignal signal) => signal switch { AwaitVoid closed => closed.Reason };
    private static string Details(AwaitChildResult outcome) => outcome switch { AwaitChildDone done => done.Details };
}

public sealed class AwaitShortDeadline : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<AwaitShortDeadline>("invoice-short-deadline");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx) =>
        (await ctx.Wait(until: ctx.Now.AddSeconds(2))) switch
        {
            WorkflowSignal<AwaitInvoiceSignal> notice => notice.Signal switch { AwaitVoid closed => closed.Reason },
            WorkflowDeadline => "deadline",
        };
}

[AkkaSerializable(Manifest = "await-entity-state-v1")]
public sealed record AwaitEntityState(
    [property: AkkaField(0)] bool Issued,
    [property: AkkaField(1)] string? Outcome,
    [property: AkkaField(2)] System.Collections.Immutable.ImmutableArray<string> Requests,
    [property: AkkaField(3)] int StopCount,
    [property: AkkaField(4)] WorkflowSignalStatus? SignalStatus) : IAwaitInvoiceProtocol;

[AkkaSerializable(Manifest = "await-entity-command-v1")]
public readonly union AwaitEntityCommand(AwaitIssue, AwaitRead, AwaitStop, AwaitStopIntent) : IAwaitInvoiceProtocol;
public readonly union AwaitEntityOutcome(AwaitFinished, AwaitStopDelivered);

[AkkaSerializable(Manifest = "await-entity-issue-v1")]
public sealed record AwaitIssue([property: AkkaField(0)] bool UsesPrice) : IAwaitInvoiceProtocol, IReplies<AwaitEntityCommand, AwaitEntityReply>
{
    public AwaitEntityCommand ToCommand() => this;
}

[AkkaSerializable(Manifest = "await-entity-read-v1")]
public sealed record AwaitRead([property: AkkaField(0)] string DeliveryId) : IAwaitInvoiceProtocol, IReplies<AwaitEntityCommand, AwaitEntityReply>
{
    public AwaitEntityCommand ToCommand() => this;
}

[AkkaSerializable(Manifest = "await-entity-stop-v1")]
public sealed record AwaitStop([property: AkkaField(0)] string Reason, [property: AkkaField(1)] string By) : IAwaitInvoiceProtocol,
    IReplies<AwaitEntityCommand, AwaitEntityReply>
{
    public AwaitEntityCommand ToCommand() => this;
}

[AkkaSerializable(Manifest = "await-entity-stop-intent-v1", AllowEmpty = true)]
public sealed record AwaitStopIntent : IAwaitInvoiceProtocol, IReplies<AwaitEntityCommand, AwaitEntityReply>
{
    public AwaitEntityCommand ToCommand() => this;
}

[AkkaSerializable(Manifest = "await-entity-reply-v1")]
public sealed record AwaitEntityReply([property: AkkaField(0)] string Value) : IAwaitInvoiceProtocol;

[AkkaSerializable(Manifest = "await-entity-event-v1")]
public readonly union AwaitEntityEvent(AwaitIssued, AwaitFinished, AwaitReadRecorded, AwaitStopDelivered, AwaitIntentStopped) : IAwaitInvoiceProtocol;

[AkkaSerializable(Manifest = "await-entity-issued-v1", AllowEmpty = true)]
public sealed record AwaitIssued : IAwaitInvoiceProtocol;

[AkkaSerializable(Manifest = "await-entity-finished-v1")]
public sealed record AwaitFinished([property: AkkaField(0)] string Outcome) : IAwaitInvoiceProtocol;

[AkkaSerializable(Manifest = "await-entity-read-recorded-v1")]
public sealed record AwaitReadRecorded([property: AkkaField(0)] string DeliveryId) : IAwaitInvoiceProtocol;

[AkkaSerializable(Manifest = "await-entity-stop-delivered-v1")]
public sealed record AwaitStopDelivered([property: AkkaField(0)] WorkflowSignalStatus Status) : IAwaitInvoiceProtocol;

[AkkaSerializable(Manifest = "await-entity-intent-stopped-v1", AllowEmpty = true)]
public sealed record AwaitIntentStopped : IAwaitInvoiceProtocol;

[AkkaSerializable(Manifest = "await-start-workflow-v1")]
public sealed record StartAwaitWorkflow(
    [property: AkkaField(0)] string Id, [property: AkkaField(1)] bool UsesPrice) : IAwaitInvoiceProtocol;

[AkkaSerializable(Manifest = "await-deliver-stop-v1")]
public sealed record DeliverAwaitStop(
    [property: AkkaField(0)] string Id, [property: AkkaField(1)] AwaitVoid Signal) : IAwaitInvoiceProtocol;

internal static class AwaitEntity
{
    public static readonly EntityDefinition<AwaitEntityState, AwaitEntityCommand, AwaitEntityEvent, AwaitEntityOutcome> Definition =
        new EntityDefinition<AwaitEntityState, AwaitEntityCommand, AwaitEntityEvent, AwaitEntityOutcome>(
            new EntityTypeName("await-entity"), _ => new(false, null, [], 0, null), Decide, OnOutcome, Evolve)
        .WorkflowEffect((StartAwaitWorkflow e) => (e.UsesPrice ? AwaitPriceV1.Definition : AwaitEntityFlow.Definition)
                .StartWithOutcome(new WorkflowId(e.Id), new AwaitInvoice(e.Id)),
            answer: (_, outcome) => new AwaitFinished(outcome))
        .Effect((EffectContext target, DeliverAwaitStop e) => target.Signal(AwaitDeadline.Definition.Of(new WorkflowId(e.Id)),
                (AwaitInvoiceSignal)e.Signal, SignalWhenNotStarted.Acknowledge),
            answer: (_, status) => new AwaitStopDelivered(status));

    private static AwaitDecision Decide(AwaitEntityState state, AwaitEntityCommand command, AwaitDecisionContext ctx) => command switch
    {
        AwaitIssue issue => ctx.Persist(new AwaitIssued()).Then(Work.Issue(new StartAwaitWorkflow(ctx.EntityId.Value, issue.UsesPrice)))
            .Reply(issue, new AwaitEntityReply("accepted")),
        AwaitRead read when read.DeliveryId == ctx.DeliveryId =>
            (state.Requests.Contains(read.DeliveryId) ? ctx.None() : ctx.Persist(new AwaitReadRecorded(read.DeliveryId)))
            .Reply(read, new AwaitEntityReply("entity replied")),
        AwaitRead read => ctx.Reply(read, new AwaitEntityReply("invalid delivery identity")),
        AwaitStop stop => ctx.Then(Work.Issue(new DeliverAwaitStop(ctx.EntityId.Value, new AwaitVoid(stop.Reason, stop.By))))
            .Reply(stop, new AwaitEntityReply("accepted")),
        AwaitStopIntent stop when state.SignalStatus is not null => ctx.Persist(new AwaitIntentStopped())
            .Reply(stop, new AwaitEntityReply("stopped")),
        AwaitStopIntent stop => ctx.Reply(stop, new AwaitEntityReply("out of order")),
    };

    private static AwaitDecision OnOutcome(AwaitEntityState state, AwaitEntityOutcome outcome, AwaitDecisionContext ctx) => outcome switch
    {
        AwaitFinished finished => ctx.Persist(finished),
        AwaitStopDelivered delivered => ctx.Persist(delivered).Then(Definition.At(ctx.EntityId).Ask(new AwaitStopIntent())),
    };

    private static AwaitEntityState Evolve(AwaitEntityState state, AwaitEntityEvent evt) => evt switch
    {
        AwaitIssued => state with { Issued = true },
        AwaitFinished finish => state with { Outcome = finish.Outcome },
        AwaitReadRecorded read => state with { Requests = state.Requests.Add(read.DeliveryId) },
        AwaitStopDelivered stop => state with { SignalStatus = stop.Status },
        AwaitIntentStopped => state with { StopCount = state.StopCount + 1 },
    };
}
