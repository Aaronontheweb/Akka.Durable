global using PersistenceTestKit = Akka.Durable.Tests.Fixtures.StrictPersistenceTestKit;
using Akka.Durable.TestKit;
using Akka.Hosting;
using Akka.Persistence.Hosting;
using Xunit;

[assembly: AssemblyFixture(typeof(Akka.Durable.Tests.Fixtures.StrictJournalFixture))]

namespace Akka.Durable.Tests.Fixtures;

// Akka may send a batch-level failure with no per-event result for an empty batch. Fail the
// suite even if the initiating actor happens to continue and its test assertions pass.
public sealed class StrictJournalFixture : IDisposable
{
    public void Dispose() => Assert.Empty(StrictTestJournal.EmptyWrites);
}

public abstract class StrictPersistenceTestKit(ITestOutputHelper? output = null)
    : Akka.Hosting.TestKit.PersistenceTestKit(output: output)
{
    protected override void ConfigureAkka(AkkaConfigurationBuilder builder, IServiceProvider provider)
    {
        base.ConfigureAkka(builder, provider);
        StrictTestJournal.Use(builder, DefaultConfiguration.GetString("akka.persistence.journal.plugin"));
    }
}

internal static class StrictJournalHosting
{
    internal static AkkaConfigurationBuilder WithStrictInMemoryJournal(this AkkaConfigurationBuilder builder) =>
        StrictTestJournal.Use(builder.WithInMemoryJournal(), "akka.persistence.journal.inmem");
}
