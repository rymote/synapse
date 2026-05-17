namespace Rymote.Synapse.Networking;

public enum FrameKind : byte
{
    Data    = 0x01,
    Control = 0x02,
    Ack     = 0x03,
    Ping    = 0x04,
    Pong    = 0x05,
    Goodbye = 0x06
}
