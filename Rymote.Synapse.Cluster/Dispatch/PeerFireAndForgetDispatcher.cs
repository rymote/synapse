using System.Buffers;
using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Cluster.Peer;
using Rymote.Synapse.Diagnostics;
using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Networking;
using Rymote.Synapse.Serialization;

namespace Rymote.Synapse.Cluster.Dispatch;

internal sealed partial class PeerFireAndForgetDispatcher
{
    private readonly IEnvelopeCodec _envelopeCodec;
    private readonly ISerializer _serializer;
    private readonly ITypeRegistry _typeRegistry;
    private readonly ILogger<PeerFireAndForgetDispatcher> _logger;

    public PeerFireAndForgetDispatcher(
        IEnvelopeCodec envelopeCodec,
        ISerializer serializer,
        ITypeRegistry typeRegistry,
        ILogger<PeerFireAndForgetDispatcher> logger)
    {
        _envelopeCodec = envelopeCodec;
        _serializer = serializer;
        _typeRegistry = typeRegistry;
        _logger = logger;
    }

    public async Task DispatchAsync<TPayload>(
        ClusterPeer peer,
        Envelope<TPayload> envelope,
        CancellationToken cancellationToken)
    {
        if (peer.Connection is null) return;

        string typeName = _typeRegistry.GetTypeName(typeof(TPayload));

        using Activity? activity = SynapseInstrumentation.ActivitySource.StartActivity(
            SynapseInstrumentationConstants.ClusterSendActivityName);
        activity?.SetTag(SynapseInstrumentationConstants.PeerIdentityTag, peer.RemoteIdentity.Value);
        activity?.SetTag(SynapseInstrumentationConstants.TypeNameTag, typeName);
        activity?.SetTag(SynapseInstrumentationConstants.PolicyTag, "fire_and_forget");

        try
        {
            ArrayBufferWriter<byte> payloadWriter = new();
            _serializer.Serialize(envelope.Payload, payloadWriter);

            EnvelopeHeader header = BuildHeader(envelope, DispatchHint.FireAndForget);

            ArrayBufferWriter<byte> envelopeWriter = new();
            _envelopeCodec.WriteEnvelope(header, payloadWriter.WrittenMemory.Span, envelopeWriter);

            await using IStream stream = await peer.Connection.OpenStreamAsync(cancellationToken);
            await stream.SendAsync(envelopeWriter.WrittenMemory, FrameKind.Data, cancellationToken);

            SynapseInstrumentation.ClusterSendCount.Add(
                1,
                new KeyValuePair<string, object?>(SynapseInstrumentationConstants.PeerIdentityTag, peer.RemoteIdentity.Value),
                new KeyValuePair<string, object?>(SynapseInstrumentationConstants.TypeNameTag, typeName),
                new KeyValuePair<string, object?>(SynapseInstrumentationConstants.OutcomeTag, "success"));
        }
        catch (Exception sendError) when (sendError is not OperationCanceledException)
        {
            activity?.SetStatus(ActivityStatusCode.Error, sendError.Message);
            SynapseInstrumentation.ClusterSendCount.Add(
                1,
                new KeyValuePair<string, object?>(SynapseInstrumentationConstants.PeerIdentityTag, peer.RemoteIdentity.Value),
                new KeyValuePair<string, object?>(SynapseInstrumentationConstants.TypeNameTag, typeName),
                new KeyValuePair<string, object?>(SynapseInstrumentationConstants.OutcomeTag, "failed"));
            LogSendFailed(_logger, sendError, peer.RemoteIdentity);
        }
    }

    private EnvelopeHeader BuildHeader<TPayload>(Envelope<TPayload> envelope, DispatchHint hint) => new()
    {
        TypeName = _typeRegistry.GetTypeName(typeof(TPayload)),
        MessageId = envelope.MessageId,
        Timestamp = envelope.Timestamp,
        CorrelationId = envelope.CorrelationId,
        PartitionKey = envelope.PartitionKey,
        TraceParent = envelope.TraceParent,
        TraceState = envelope.TraceState,
        Headers = envelope.Headers,
        DispatchHint = hint,
        Attempt = 0
    };

    [LoggerMessage(EventId = 8201, Level = LogLevel.Debug,
        Message = "FireAndForget send to peer {RemoteIdentity} failed.")]
    private static partial void LogSendFailed(ILogger logger, Exception exception, NodeIdentity remoteIdentity);
}
