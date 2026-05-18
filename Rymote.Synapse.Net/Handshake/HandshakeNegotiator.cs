namespace Rymote.Synapse.Net.Handshake;

using global::MessagePack;
using Rymote.Synapse;
using Rymote.Synapse.Net.Configuration;
using Rymote.Synapse.Networking;

public static class HandshakeNegotiator
{
    public sealed class Result
    {
        public required NodeIdentity RemoteIdentity { get; init; }
        public required int NegotiatedMaxFrameSize { get; init; }
    }

    public static async Task<Result> NegotiateAsync(
        NetTransportOptions options,
        NodeIdentity localIdentity,
        Func<ReadOnlyMemory<byte>, CancellationToken, ValueTask> sendControlFrame,
        Func<CancellationToken, ValueTask<Frame>> receiveControlFrame,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(sendControlFrame);
        ArgumentNullException.ThrowIfNull(receiveControlFrame);

        using CancellationTokenSource timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(options.HandshakeTimeout);
        CancellationToken effectiveToken = timeoutCts.Token;

        HandshakeMessage outgoing = new()
        {
            ProtocolVersion = options.ProtocolVersion,
            NodeIdentity = localIdentity.Value.ToByteArray(),
            Capabilities = [],
            MaxFrameSize = options.MaxFrameSize
        };

        byte[] outgoingBytes = MessagePackSerializer.Serialize(outgoing, cancellationToken: CancellationToken.None);
        await sendControlFrame(outgoingBytes, effectiveToken);

        Frame incomingFrame;
        try
        {
            incomingFrame = await receiveControlFrame(effectiveToken);
        }
        catch (OperationCanceledException) when (timeoutCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException("Handshake timed out.");
        }

        if (incomingFrame.Kind != FrameKind.Control)
        {
            throw new InvalidOperationException(
                $"Expected first frame to be Control, got {incomingFrame.Kind}.");
        }

        HandshakeMessage incoming = MessagePackSerializer.Deserialize<HandshakeMessage>(
            incomingFrame.Payload, cancellationToken: CancellationToken.None);

        if (incoming.ProtocolVersion != options.ProtocolVersion)
        {
            throw new InvalidOperationException(
                $"Handshake protocol version mismatch: peer={incoming.ProtocolVersion}, self={options.ProtocolVersion}.");
        }

        if (incoming.NodeIdentity is null || incoming.NodeIdentity.Length != 16)
        {
            throw new InvalidOperationException(
                $"Handshake NodeIdentity must be 16 bytes; got {incoming.NodeIdentity?.Length ?? 0}.");
        }

        if (incoming.MaxFrameSize <= 0)
        {
            throw new InvalidOperationException(
                $"Handshake MaxFrameSize must be positive; got {incoming.MaxFrameSize}.");
        }

        return new Result
        {
            RemoteIdentity = new NodeIdentity(new Guid(incoming.NodeIdentity)),
            NegotiatedMaxFrameSize = Math.Min(options.MaxFrameSize, incoming.MaxFrameSize)
        };
    }
}
