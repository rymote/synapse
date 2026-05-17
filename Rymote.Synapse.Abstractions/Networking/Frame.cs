namespace Rymote.Synapse.Networking;

public readonly record struct Frame(FrameKind Kind, uint StreamId, ReadOnlyMemory<byte> Payload);
