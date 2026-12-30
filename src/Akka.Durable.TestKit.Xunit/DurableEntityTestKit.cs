using System.Diagnostics.CodeAnalysis;
using Akka.Actor;
using Akka.Cluster.Sharding;
using Akka.Hosting;
using Akka.Persistence.TestKit;
using Akka.Reminders;
using Akka.Reminders.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Akka.Durable.TestKit;

/// <summary>
/// Base class for hosted durable entity tests.
/// </summary>
/// <remarks>
/// <para>Each test gets a fresh host with:</para>
/// <list type="bullet">
/// <item>the Akka.Persistence TestKit journal and snapshot store (with fault injection via
/// <c>WithJournalWrite</c>, <c>WithSnapshotSave</c>, ...);</item>
/// <item>Akka.Reminders running locally with in-memory storage, delivering to durable entities in either
/// hosting mode;</item>
/// <item><see cref="IEntityRefs{TCommand}"/> and <see cref="IDurableEntityRefs{TCommand,TState,TEvent}"/> registered
/// for injection.</item>
/// </list>
/// <para>Register entities in <see cref="ConfigureEntities"/>, typically with
/// <c>WithDurableEntity(definition)</c>.</para>
/// </remarks>
public abstract class DurableEntityTestKit(
    ITestOutputHelper? output = null,
    string? actorSystemName = null,
    TimeSpan? startupTimeout = null,
    LogLevel logLevel = LogLevel.Information)
    : Akka.Hosting.TestKit.PersistenceTestKit(actorSystemName, output, startupTimeout, logLevel)
{
    /// <summary>Test-friendly reminder settings: short slippage and fast retries.</summary>
    protected virtual ReminderSettings ReminderSettings { get; } = new()
    {
        MaxSlippage = TimeSpan.FromMilliseconds(500),
        MaxDeliveryAttempts = 3,
        RetryBackoffBase = TimeSpan.FromMilliseconds(100),
    };

    /// <summary>
    /// The storage behind the test host's reminders. In memory by default. Override it to wrap the storage, for
    /// example to make storing a reminder fail on demand.
    /// </summary>
    protected virtual IReminderStorage CreateReminderStorage(ActorSystem system) => new InMemoryReminderStorage();

    /// <summary>
    /// Run with <c>akka.actor.serialize-messages = on</c>, so every message is serialized and deserialized as
    /// if it crossed the network. Off by default.
    /// </summary>
    protected virtual bool VerifyMessageSerialization => false;

    /// <summary>Register durable entities (and any other actors) for the test host.</summary>
    protected abstract void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider);

    /// <summary>Register application services used by workflow and entity calls.</summary>
    protected virtual void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
    }

    protected sealed override void ConfigureServices(HostBuilderContext context, IServiceCollection services)
    {
        base.ConfigureServices(context, services);
        services.AddDurableEntities();
        ConfigureTestServices(context, services);
    }

    protected sealed override void ConfigureAkka(AkkaConfigurationBuilder builder, IServiceProvider provider)
    {
        base.ConfigureAkka(builder, provider);
        StrictTestJournal.Use(builder, DefaultConfiguration.GetString("akka.persistence.journal.plugin"));

        if (VerifyMessageSerialization)
        {
            builder.AddHocon("akka.actor.serialize-messages = on", HoconAddMode.Prepend);
            BindFaultInjection(builder);
        }

        builder.WithDurableEntityReminders(reminders => reminders
            .WithStorage(CreateReminderStorage)
            .WithSettings(ReminderSettings));

        ConfigureEntities(builder, provider);
    }

    // The persistence TestKit sends its interceptors to the journal as messages. They have no serializer binding, which
    // Akka.NET requires by default, so WithJournalWrite and its siblings would time out. Bind only them to JSON.
    private static void BindFaultInjection(AkkaConfigurationBuilder builder)
    {
        Type[] messages =
        [
            typeof(TestJournal.UseWriteInterceptor), typeof(TestJournal.UseRecoveryInterceptor),
            typeof(TestJournal.UseConnectionInterceptor), typeof(TestSnapshotStore.UseSaveInterceptor),
            typeof(TestSnapshotStore.UseLoadInterceptor), typeof(TestSnapshotStore.UseDeleteInterceptor),
            typeof(TestSnapshotStore.UseConnectionInterceptor),
        ];
        foreach (var message in messages)
            builder.AddHocon(
                $"akka.actor.serialization-bindings {{ \"{message.FullName}, {message.Assembly.GetName().Name}\" = json }}",
                HoconAddMode.Prepend);
    }

    /// <summary>The typed reference factory for an entity type, as application code would inject it.</summary>
    protected IEntityRefs<TCommand> EntityRefs<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand>() =>
        Host.Services.GetRequiredService<IEntityRefs<TCommand>>();

    /// <summary>A logical reference to one entity.</summary>
    protected IEntityRef<TCommand> EntityRef<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand>(string entityId) =>
        EntityRefs<TCommand>().Get(new EntityId(entityId));

    /// <summary>The state-aware reference factory for an entity type, as application code would inject it.</summary>
    protected IDurableEntityRefs<TCommand, TState, TEvent> DurableEntityRefs<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand, TState, TEvent>() =>
        Host.Services.GetRequiredService<IDurableEntityRefs<TCommand, TState, TEvent>>();

    /// <summary>A reference to one entity that can also read its state.</summary>
    protected IDurableEntityRef<TCommand, TState, TEvent> DurableEntityRef<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand, TState, TEvent>(string entityId) =>
        DurableEntityRefs<TCommand, TState, TEvent>().Get(new EntityId(entityId));

    /// <summary>Reads pending work grouped by operation and continuation.</summary>
    protected async Task<IReadOnlyList<PendingWorkGroup>> PendingWork<TCommand>(string entityId)
    {
        var region = ActorRegistry.For(Sys).Get<EntityRegion<TCommand>>();
        var reply = await region.Ask<PendingWorkReply>(
            new ShardingEnvelope(entityId, GetPendingWork.Instance), System.Threading.Timeout.InfiniteTimeSpan, AskCancellation());
        return reply.Groups.IsDefault ? [] : reply.Groups;
    }

    /// <summary>The current test's cancellation token, for awaited calls.</summary>
    protected static CancellationToken TestCancellation => TestContext.Current.CancellationToken;

    /// <summary>Default bound for <see cref="AskCancellation"/>.</summary>
    protected virtual TimeSpan DefaultAskTimeout => TimeSpan.FromSeconds(15);

    /// <summary>
    /// A token for one <see cref="IEntityRef{TCommand}.Ask{TReply}"/> that cancels after
    /// <paramref name="timeout"/> (default <see cref="DefaultAskTimeout"/>) or when the test is cancelled,
    /// so a lost message fails the test instead of hanging the run.
    /// </summary>
    protected CancellationToken AskCancellation(TimeSpan? timeout = null)
    {
        var cts = CancellationTokenSource.CreateLinkedTokenSource(TestCancellation);
        cts.CancelAfter(timeout ?? DefaultAskTimeout);
        return cts.Token;
    }
}
