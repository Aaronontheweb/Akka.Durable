using System.Collections.Immutable;
using Akka.Actor;
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Fixtures.Campaigns;
using Akka.Serialization;
using Xunit;

namespace Akka.Durable.Tests;

public sealed class StoredWorkBytesSpecs : IAsyncLifetime
{
    private readonly ActorSystem _system = ActorSystem.Create("stored-work-bytes",
        BootstrapSetup.Create().And(SerializationSetup.Create(system =>
            [DurableEntitySerializer.CreateSerializerDetails(system),
             CounterSerializer.CreateSerializerDetails(system),
             CampaignSerializer.CreateSerializerDetails(system)])));

    private static readonly ImmutableDictionary<string, string> Headers =
        ImmutableDictionary<string, string>.Empty.Add("request-id", "r-42");

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;
    public async ValueTask DisposeAsync() => await _system.Terminate();

    private T RoundTrip<T>(T original, string expectedManifest) where T : notnull
    {
        var serializer = _system.Serialization.FindSerializerFor(original);
        Assert.Equal(22560, serializer.Identifier);
        var manifest = Akka.Serialization.Serialization.ManifestFor(serializer, original);
        Assert.Equal(expectedManifest, manifest);
        var bytes = serializer.ToBinary(original);
        var roundTrip = Assert.IsType<T>(_system.Serialization.Deserialize(bytes, serializer.Identifier, manifest));
        Assert.Equal(bytes, serializer.ToBinary(roundTrip));
        return roundTrip;
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Stored_call_and_pending_snapshot_round_trip_the_arguments_policy_context_continuations_and_headers(bool headers)
    {
        var request = new IncrementViaService(3, true);
        var call = Assert.IsType<StoredCall>(WorkRuntime.Store(Counter.Compute(request), DateTimeOffset.UnixEpoch,
            headers ? Headers : null));
        var read = RoundTrip(call, "durable-stored-call-v1");

        Assert.Equal(call.Arguments.ToArray(), read.Arguments.ToArray());
        Assert.Equal(call.Options.Then, read.Options.Then);
        Assert.Equal(call.Options.GaveUp, read.Options.GaveUp);
        Assert.Equal(request, read.Options.Context);
        Assert.Equal(1, read.Options.AttemptLimit);
        Assert.Equal(headers ? "r-42" : null, read.Options.Headers?.GetValueOrDefault("request-id"));

        var snapshot = new EntitySnapshot(new CounterState(1, false, request), [new PendingWork(2, call, 1, DateTimeOffset.UnixEpoch)]);
        var recovered = RoundTrip(snapshot, "durable-entity-work-snapshot-v1");
        Assert.Equal(snapshot.State, recovered.State);
        var pending = Assert.Single(recovered.Pending);
        Assert.Equal(2, pending.Sequence);
        Assert.Equal(1, pending.Attempt);
        Assert.IsType<StoredCall>(pending.Work);
        Assert.Equal(headers ? "r-42" : null, pending.Headers?.GetValueOrDefault("request-id"));
    }

    [Fact]
    public void Ask_signal_start_and_work_bookkeeping_have_their_own_manifests()
    {
        var entity = new EntityId("c-1");
        var workflow = Billing.CampaignOf(entity);
        var ask = Assert.IsType<StoredAsk>(WorkRuntime.Store(Counter.Definition.At(entity).Ask(new Increment(1)), DateTimeOffset.UnixEpoch, Headers));
        var signal = Assert.IsType<StoredSignal>(WorkRuntime.Store(Campaign.Definition.Of(workflow).Signal(new Paid()), DateTimeOffset.UnixEpoch, Headers));
        var start = Assert.IsType<StoredStart>(WorkRuntime.Store(Campaign.Definition.Start(workflow,
            Billing.InputOf(entity, DateTimeOffset.UnixEpoch)), DateTimeOffset.UnixEpoch, Headers));
        Assert.Equal(ask.Command, RoundTrip(ask, "durable-stored-ask-v1").Command);
        Assert.Equal(signal.Signal, RoundTrip(signal, "durable-stored-signal-v1").Signal);
        Assert.Equal(start.Input, RoundTrip(start, "durable-stored-start-v1").Input);
        RoundTrip(new WorkAttemptStarted(2, 3, DateTimeOffset.UnixEpoch), "durable-work-attempt-v1");
        RoundTrip(new WorkSettled(2, (int)WorkStage.GaveUp), "durable-work-settled-v1");
    }

    [Fact]
    public void Reusing_a_call_site_captures_the_current_arguments_and_context()
    {
        var firstRequest = new IncrementViaService(3, true);
        var secondRequest = new IncrementViaService(7, false);
        var first = Assert.IsType<StoredCall>(WorkRuntime.Store(Counter.Compute(firstRequest), DateTimeOffset.UnixEpoch, null));
        var second = Assert.IsType<StoredCall>(WorkRuntime.Store(Counter.Compute(secondRequest), DateTimeOffset.UnixEpoch, null));

        Assert.Equal(first.Method, second.Method);
        Assert.Equal(firstRequest, first.Arguments[0].Value);
        Assert.Equal(secondRequest, second.Arguments[0].Value);
        Assert.Equal(secondRequest, second.Options.Context);
    }

    [Theory]
    [InlineData("durable-effect-issued-v1")]
    [InlineData("durable-effect-retried-v1")]
    [InlineData("durable-effect-acknowledged-v1")]
    [InlineData("durable-effect-gave-up-v1")]
    [InlineData("durable-entity-snapshot-v1")]
    public void The_framework_serializer_refuses_a_removed_manifest(string manifest)
    {
        var error = Assert.Throws<System.Runtime.Serialization.SerializationException>(() =>
            _system.Serialization.Deserialize([0x80], 22560, manifest));
        Assert.Contains($"Unknown generated serializer manifest [{manifest}]", error.Message);
    }
}
