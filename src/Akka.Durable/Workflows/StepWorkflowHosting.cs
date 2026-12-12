using System.Diagnostics.CodeAnalysis;
using Akka.Hosting;
using Akka.Reminders;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable;

public static class StepWorkflowHosting
{
    /// <summary>Hosts a step workflow on the durable entity engine.</summary>
    public static AkkaConfigurationBuilder WithStepWorkflow<
        [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TStep,
        [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TSignal,
        [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TAnswer,
        [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TOutcome>(
        this AkkaConfigurationBuilder builder, StepWorkflow<TStep, TSignal, TAnswer, TOutcome> workflow,
        ShardedHosting? sharding = null, EntityOptions? options = null)
        where TStep : notnull where TSignal : notnull where TAnswer : notnull where TOutcome : notnull
    {
        ArgumentNullException.ThrowIfNull(workflow);
        var name = new EntityTypeName(workflow.Name.Value);
        if (!DurableEntityHostingExtensions.SurfaceSourcesFor(builder).StepWorkflows.TryAdd(name.Value,
                (workflow.Engine, EffectNames.ExplicitManifest)))
            throw new InvalidOperationException($"Workflow [{name.Value}] is registered twice. Choose a unique workflow name.");
        ReminderMessageTypes.Register<StepWake>();

        builder.WithActors((system, _, resolver) =>
        {
            var services = resolver.GetService<IServiceProvider>();
            workflow.Validate(services, EffectNames.ExplicitManifest);
            DurableEntityHostingExtensions.EnsureSerializable(system, "Step workflow", name,
                workflow.Engine.Surface.Select(entry => entry.Payload).Distinct().ToArray());
        });

        var entityOptions = options ?? EntityOptions.Default;
        var settings = entityOptions with
        {
            PersistenceIdFactory = entityOptions.PersistenceIdFactory == EntityOptions.DefaultPersistenceIdFactory
                ? (id, type) => $"step-workflow|{type.Value}|{id.Value}"
                : entityOptions.PersistenceIdFactory,
            SnapshotEvery = 0,
        };
        var definition = new EntityDefinition<StepRunState, StepCommand, IStepEvent>(
            name, _ => StepRunState.Empty, (_, _, ctx) => ctx.Unhandled(), (state, entry) => state.Apply(entry), settings)
        {
            StepWorkflow = workflow.Engine,
            Effects = workflow.Effects,
        };
        builder.HostEntity<StepRunState, StepCommand, IStepEvent, StepRegion<TStep, TSignal, TAnswer, TOutcome>>(
            definition, sharding);
        return builder.WithActors(async (system, registry, resolver) =>
        {
            var services = resolver.GetService<IServiceProvider>();
            var region = await registry.GetAsync<StepRegion<TStep, TSignal, TAnswer, TOutcome>>();
            WorkTargetRoute.Register(system, workflow: true, name.Value, new(region, typeof(TSignal), typeof(TStep),
                typeof(TOutcome), Headers: services.GetService<HeaderPropagation>(),
                Step: workflow.Engine, PackOutcome: workflow.PackOutcome));
        });
    }

    private sealed class StepRegion<TStep, TSignal, TAnswer, TOutcome>;
}
