using System.Collections.Immutable;
using Akka.Actor;
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Fixtures.Campaigns;
using Akka.Serialization;
using Akka.Serialization.V2;
using Xunit;

namespace Akka.Durable.Tests;

public sealed class StoredWorkBytesSpecs : IAsyncLifetime
{
    private readonly ActorSystem _system = ActorSystem.Create("stored-work-bytes",
        BootstrapSetup.Create().And(SerializationSetup.Create(system =>
            [DurableEntitySerializer.CreateSerializerDetails(system),
             CounterSerializer.CreateSerializerDetails(system),
             WorkValueSerializer.CreateSerializerDetails(system),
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
        var read = RoundTrip(call, "durable-stored-call-v2");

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
    public void Scalar_arguments_and_context_round_trip_with_their_exact_types()
    {
        object?[] values =
        [
            null, false, byte.MaxValue, sbyte.MinValue, short.MinValue, ushort.MaxValue, int.MinValue, uint.MaxValue,
            long.MinValue, ulong.MaxValue, 1.25f, -1.25d, 123.456m, 'Ω', "test",
            Guid.Parse("747fe18a-c533-42e1-a1eb-a8fb0ba3927f"), DateTime.UnixEpoch.AddTicks(7),
            DateTimeOffset.UnixEpoch.ToOffset(TimeSpan.FromHours(5)).AddTicks(7), TimeSpan.FromTicks(-7),
            SignedMode.Reverse, WideMode.Maximum, Options.First | Options.Second,
        ];

        foreach (var value in values)
        {
            var arg = new StoredArgument((int)StoredArgumentKind.Value, value);
            var opts = new StoredWorkOptions(DateTimeOffset.UnixEpoch, default, default, 1, value, GiveUpHasReason: true);
            var readArg = RoundTrip(arg, "durable-work-argument-v2");
            var readOpts = RoundTrip(opts, "durable-work-options-v3");
            Assert.Equal(value?.GetType(), readArg.Value?.GetType());
            Assert.Equal(value?.GetType(), readOpts.Context?.GetType());
            Assert.Equal(value, readArg.Value);
            Assert.Equal(value, readOpts.Context);
            Assert.True(readOpts.GiveUpHasReason);
        }
    }

    [Fact]
    public void A_removed_enum_value_fails_while_reading_the_stored_argument()
    {
        var type = typeof(SignedMode);
        var removed = new WorkEnum(type.FullName!, type.Assembly.GetName().Name!, 7);
        var argument = new StoredArgument((int)StoredArgumentKind.Value, removed);
        var serializer = _system.Serialization.FindSerializerFor(argument);
        var bytes = serializer.ToBinary(argument);

        var failure = Assert.ThrowsAny<Exception>(() =>
            _system.Serialization.Deserialize(bytes, serializer.Identifier, "durable-work-argument-v2"));
        Assert.Contains(type.FullName!, failure.ToString());
        Assert.Contains("0x7", failure.ToString());
    }

    private enum SignedMode : sbyte { Reverse = -1 }
    private enum WideMode : ulong { Maximum = ulong.MaxValue }
    [Flags]
    private enum Options : uint { First = 1, Second = 2 }

    [Fact]
    public void A_plain_application_value_can_use_an_existing_serializer_binding()
    {
        var value = new ReceiptId("r-42");
        var arg = new StoredArgument((int)StoredArgumentKind.Value, value);
        var options = new StoredWorkOptions(DateTimeOffset.UnixEpoch, default, default, 1, value);

        Assert.Equal(value, RoundTrip(arg, "durable-work-argument-v2").Value);
        Assert.Equal(value, RoundTrip(options, "durable-work-options-v3").Context);
    }

    [Fact]
    public void Ask_signal_start_and_work_bookkeeping_have_their_own_manifests()
    {
        var entity = new EntityId("c-1");
        var workflow = Billing.CampaignOf(entity);
        var ask = Assert.IsType<StoredAsk>(WorkRuntime.Store(Counter.Definition.At(entity).Ask(new Increment(1)), DateTimeOffset.UnixEpoch, Headers));
        var signal = Assert.IsType<StoredSignal>(WorkRuntime.Store(CampaignDelivery.Definition.Of(workflow).Signal(new Paid()), DateTimeOffset.UnixEpoch, Headers));
        var start = Assert.IsType<StoredStart>(WorkRuntime.Store(CampaignDelivery.Definition.Start(workflow,
            Billing.InputOf(entity, DateTimeOffset.UnixEpoch)), DateTimeOffset.UnixEpoch, Headers));
        Assert.Equal(ask.Command, RoundTrip(ask, "durable-stored-ask-v2").Command);
        Assert.Equal(signal.Signal, RoundTrip(signal, "durable-stored-signal-v2").Signal);
        Assert.Equal(start.Input, RoundTrip(start, "durable-stored-start-v2").Input);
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

[AkkaSerializable(Manifest = "test-receipt-id-v1")]
internal sealed record ReceiptId([property: AkkaField(0)] string Value);

internal interface IWorkValueTestProtocol;

[AkkaSerializer<IWorkValueTestProtocol>("work-value-test", 22561)]
[AkkaSerializerIncludes<ReceiptId>]
internal sealed partial class WorkValueSerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}
