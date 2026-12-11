using Akka;
using Akka.Actor;
using Akka.Reminders;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Akka.Durable.TestKit;

/// <summary>A hosted step workflow fixture with a controllable decision clock and reminder delivery.</summary>
public abstract class DurableStepWorkflowTestKit(ITestOutputHelper? output = null, LogLevel logLevel = LogLevel.Information)
    : DurableEntityTestKit(output, logLevel: logLevel)
{
    private readonly TestClock _clock = new();

    protected DateTimeOffset UtcNow => _clock.Now;

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
        base.ConfigureTestServices(context, services);
        services.AddSingleton<ITimeProvider>(_clock);
    }

    /// <summary>Sets the workflow clock and delivers a reminder read from the store.</summary>
    protected void DeliverReminder(ScheduledReminder reminder)
    {
        _clock.AdvanceTo(reminder.DueTimeUtc);
        new DurableEntityReminderResolver(Sys).DeliverReminder(reminder.Entity,
            new ReminderEnvelope(reminder.Entity, reminder.Key, reminder.DueTimeUtc, reminder.Deadline, reminder.Message));
    }

    /// <summary>Sets the decision clock to the given time, including before the host starts.</summary>
    protected void AdvanceClockTo(DateTimeOffset utcNow) => _clock.Set(utcNow);

    private sealed class TestClock : ITimeProvider
    {
        private readonly long _start = System.Diagnostics.Stopwatch.GetTimestamp();
        private long _ticks = DateTimeOffset.UtcNow.UtcTicks;

        public DateTimeOffset Now => new(Interlocked.Read(ref _ticks), TimeSpan.Zero);
        public TimeSpan MonotonicClock => System.Diagnostics.Stopwatch.GetElapsedTime(_start);
        public TimeSpan HighResMonotonicClock => MonotonicClock;

        public void Set(DateTimeOffset at) => Interlocked.Exchange(ref _ticks, at.UtcTicks);

        public void AdvanceTo(DateTimeOffset at)
        {
            long previous;
            do
            {
                previous = Interlocked.Read(ref _ticks);
                if (at.UtcTicks <= previous) return;
            } while (Interlocked.CompareExchange(ref _ticks, at.UtcTicks, previous) != previous);
        }
    }
}
