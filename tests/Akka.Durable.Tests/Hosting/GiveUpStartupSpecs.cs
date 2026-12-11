// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Actor;
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Fixtures.Checkouts;
using Akka.Event;
using Akka.Hosting;
using Akka.Reminders;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

/// <summary>Starts a host the way an application would, and reports whether it started.</summary>
internal static class StartupProbe
{
    /// <summary>The failure of the start, or null when the host started. The host is stopped either way.</summary>
    public static async Task<Exception?> Start(
        Action<IServiceCollection> handlers, Action<AkkaConfigurationBuilder> akka, bool reminders = true)
    {
        var ct = TestContext.Current.CancellationToken;
        using var host = new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddDurableEntities();
                handlers(services);
                services.AddAkka("startup-probe", builder =>
                {
                    if (reminders)
                        builder.WithLocalReminders(r => r.WithResolver(system => new DurableEntityReminderResolver(system)));
                    akka(builder);
                });
            })
            .Build();

        try
        {
            await host.StartAsync(ct);
            return null;
        }
        catch (Exception failure)
        {
            return failure;
        }
        finally
        {
            await host.StopAsync(ct);
        }
    }

    /// <summary>The message of the failure and of every failure inside it.</summary>
    public static IEnumerable<string> Messages(Exception? failure)
    {
        if (failure is null) yield break;
        yield return failure.Message;
        var inner = failure is AggregateException aggregate ? aggregate.InnerExceptions : [failure.InnerException!];
        foreach (var message in inner.Where(e => e is not null).SelectMany(Messages)) yield return message;
    }

    public static void AssertStarted(Exception? failure) =>
        Assert.True(failure is null, $"The host did not start: {failure}");

    public static AkkaConfigurationBuilder HostCounter(
        AkkaConfigurationBuilder builder, EntityDefinition<CounterState, CounterCommand, CounterEvent> definition) =>
        builder.WithCustomSerializer(CounterSerializer.CreateSerializerDetails).WithDurableEntity(definition);

    public static AkkaConfigurationBuilder HostCheckouts(AkkaConfigurationBuilder builder) =>
        builder.WithCustomSerializer(CheckoutSerializer.CreateSerializerDetails).WithDurableWorkflow(Checkout.Definition);
}

public sealed class GiveUpStartupSpecs
{
    [Theory]
    [InlineData("a bounded policy")]
    [InlineData("a guard")]
    [InlineData("a deadline")]
    public async Task A_stop_condition_without_a_give_up_mapping_fails_at_host_start(string condition)
    {
        var definition = Counter.CreateDefinition(effects: effects => effects.Effect((Gate gate, Noop _) => gate.WaitAsync(Durable.Token)));
        var effect = definition.Effects[typeof(Noop)];
        var invalid = condition switch
        {
            "a bounded policy" => effect with { Retry = Retry.Once },
            "a guard" => effect with { Guard = (_, _) => false },
            "a deadline" => effect with { Deadline = _ => DateTimeOffset.UnixEpoch },
            _ => throw new ArgumentOutOfRangeException(nameof(condition)),
        };
        definition = definition with { Effects = definition.Effects.SetItem(typeof(Noop), invalid) };
        var error = await StartupProbe.Start(services => services.AddSingleton<Gate>(),
            builder => StartupProbe.HostCounter(builder, definition));

        Assert.Contains(StartupProbe.Messages(error), message =>
            message.Contains($"Effect<Noop> has {condition}") && message.Contains("Add gaveUp:"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Registered_services_do_not_change_hosting_requirements_before_work_is_issued(bool withWorkflow)
    {
        var result = await StartupProbe.Start(
            services => services.AddSingleton<EffectRecorder>().AddSingleton<Gate>().AddScoped<ScopedRecorder>()
                .AddCounterServices().AddSingleton<ICheckoutServices, CheckoutServices>(),
            builder =>
            {
                StartupProbe.HostCounter(builder, Counter.Definition);
                if (withWorkflow)
                    StartupProbe.HostCheckouts(builder);
            }, reminders: withWorkflow);
        StartupProbe.AssertStarted(result);
    }
}
