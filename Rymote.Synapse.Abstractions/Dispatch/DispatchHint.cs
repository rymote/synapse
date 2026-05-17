namespace Rymote.Synapse.Dispatch;

public enum DispatchHint : byte
{
    Unspecified = 0,
    Synchronous = 1,
    FireAndForget = 2,
    AtLeastOnce = 3
}
