using System.Buffers;
using System.Diagnostics;
using System.Reflection;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Cluster.Wire;
using Rymote.Synapse.Diagnostics;
using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Internal;
using Rymote.Synapse.Networking;
using Rymote.Synapse.Serialization;

namespace Rymote.Synapse.Cluster.Internal;

internal sealed partial class EnvelopeReceiverLoop
{
    private readonly SynapseBus _bus;
    private readonly ITypeRegistry _typeRegistry;
    private readonly ISerializer _serializer;
    private readonly IEnvelopeCodec _envelopeCodec;
    private readonly ILogger<EnvelopeReceiverLoop> _logger;
    private readonly NodeIdentity _sourceNodeIdentity;
    private readonly Func<Guid, ClusterAck, bool> _routeAckToDispatcher;

    public EnvelopeReceiverLoop(
        SynapseBus bus,
        ITypeRegistry typeRegistry,
        ISerializer serializer,
        IEnvelopeCodec envelopeCodec,
        NodeIdentity sourceNodeIdentity,
        Func<Guid, ClusterAck, bool> routeAckToDispatcher,
        ILogger<EnvelopeReceiverLoop> logger)
    {
        _bus = bus;
        _typeRegistry = typeRegistry;
        _serializer = serializer;
        _envelopeCodec = envelopeCodec;
        _sourceNodeIdentity = sourceNodeIdentity;
        _routeAckToDispatcher = routeAckToDispatcher;
        _logger = logger;
    }

    public async Task RunAsync(IStream stream, CancellationToken cancellationToken)
    {
        await RunAsync(stream, firstFrame: null, cancellationToken);
    }

    public async Task RunAsync(IStream stream, Frame? firstFrame, CancellationToken cancellationToken)
    {
        try
        {
            if (firstFrame is not null)
            {
                await DispatchFrameAsync(stream, firstFrame.Value, cancellationToken);
            }

            await foreach (Frame frame in stream.ReceiveAsync(cancellationToken))
            {
                await DispatchFrameAsync(stream, frame, cancellationToken);
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception unexpected)
        {
            LogReceiverLoopFailed(_logger, unexpected, _sourceNodeIdentity);
        }
    }

    private async Task DispatchFrameAsync(IStream stream, Frame frame, CancellationToken cancellationToken)
    {
        switch (frame.Kind)
        {
            case FrameKind.Data:
                await HandleDataFrameAsync(stream, frame, cancellationToken);
                break;
            case FrameKind.Ack:
                HandleAckFrame(frame);
                break;
        }
    }

    private async Task HandleDataFrameAsync(IStream stream, Frame frame, CancellationToken cancellationToken)
    {
        ReadOnlySequence<byte> envelopeSequence = new(frame.Payload);
        (EnvelopeHeader header, ReadOnlySequence<byte> payloadSequence) = _envelopeCodec.ReadEnvelope(envelopeSequence);
        ReadOnlyMemory<byte> payloadBytes = payloadSequence.IsEmpty
            ? ReadOnlyMemory<byte>.Empty
            : payloadSequence.ToArray();

        using Activity? activity = SynapseInstrumentation.ActivitySource.StartActivity(
            SynapseInstrumentationConstants.ClusterReceiveActivityName);
        activity?.SetTag(SynapseInstrumentationConstants.SourcePeerIdentityTag, _sourceNodeIdentity.Value);
        activity?.SetTag(SynapseInstrumentationConstants.TypeNameTag, header.TypeName);
        activity?.SetTag(SynapseInstrumentationConstants.MessageIdTag, header.MessageId);

        Type runtimeType;
        try
        {
            runtimeType = _typeRegistry.ResolveType(header.TypeName);
        }
        catch (KeyNotFoundException unknownType)
        {
            LogUnknownTypeName(_logger, unknownType, header.TypeName);
            await TrySendAckAsync(stream, header, ClusterDispatchOutcome.Dropped, cancellationToken);
            return;
        }

        object payload = EnvelopeReconstructor.Deserialize(runtimeType, _serializer, payloadBytes);
        object envelope = EnvelopeReconstructor.BuildEnvelope(runtimeType, payload, header);

        ClusterDispatchOutcome outcome = ClusterDispatchOutcome.Handled;
        try
        {
            await DispatchInboundReflectively(runtimeType, envelope, cancellationToken);
        }
        catch (Exception dispatchError) when (dispatchError is not OperationCanceledException)
        {
            outcome = ClusterDispatchOutcome.DeadLetteredLocally;
            activity?.SetStatus(ActivityStatusCode.Error, dispatchError.Message);
            LogDispatchFailed(_logger, dispatchError, header.MessageId);
        }

        if (ShouldAck(header.DispatchHint))
        {
            await TrySendAckAsync(stream, header, outcome, cancellationToken);
        }
    }

    private static bool ShouldAck(DispatchHint hint) =>
        hint != DispatchHint.FireAndForget;

    private async Task DispatchInboundReflectively(Type runtimeType, object envelope, CancellationToken cancellationToken)
    {
        MethodInfo method = typeof(SynapseBus)
            .GetMethod(nameof(SynapseBus.DispatchInboundAsync), BindingFlags.Instance | BindingFlags.NonPublic)!
            .MakeGenericMethod(runtimeType);
        Task task = (Task)method.Invoke(_bus, [envelope, _sourceNodeIdentity, cancellationToken])!;
        await task;
    }

    private void HandleAckFrame(Frame frame)
    {
        ClusterAck ack = ControlFrameEncoder.DecodeAck(frame.Payload);
        if (ack.MessageId.Length != 16) return;
        Guid messageId = new(ack.MessageId);
        _routeAckToDispatcher(messageId, ack);
    }

    private static async Task TrySendAckAsync(
        IStream stream,
        EnvelopeHeader header,
        ClusterDispatchOutcome outcome,
        CancellationToken cancellationToken)
    {
        ClusterAck ack = new()
        {
            MessageId = header.MessageId.ToByteArray(),
            Outcome = (byte)outcome
        };
        byte[] ackPayload = ControlFrameEncoder.EncodeAck(ack);
#pragma warning disable CA1031
        try
        {
            await stream.SendAsync(ackPayload, FrameKind.Ack, cancellationToken);
        }
        catch { }
#pragma warning restore CA1031
    }

    [LoggerMessage(EventId = 8401, Level = LogLevel.Warning,
        Message = "Unknown type name '{TypeName}' in inbound envelope; dropping.")]
    private static partial void LogUnknownTypeName(ILogger logger, Exception exception, string typeName);

    [LoggerMessage(EventId = 8402, Level = LogLevel.Error,
        Message = "Inbound dispatch failed for message {MessageId}.")]
    private static partial void LogDispatchFailed(ILogger logger, Exception exception, Guid messageId);

    [LoggerMessage(EventId = 8403, Level = LogLevel.Error,
        Message = "Envelope receiver loop for peer {RemoteIdentity} terminated unexpectedly.")]
    private static partial void LogReceiverLoopFailed(ILogger logger, Exception exception, NodeIdentity remoteIdentity);
}
