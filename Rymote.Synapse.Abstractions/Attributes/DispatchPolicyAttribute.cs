namespace Rymote.Synapse.Attributes;

using System.Threading.Channels;
using Rymote.Synapse.Dispatch;

[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct, Inherited = false)]
public sealed class DispatchPolicyAttribute(DispatchKind kind) : Attribute
{
    public DispatchKind Kind { get; } = kind;
    public int Capacity { get; init; } = 1024;
    public BoundedChannelFullMode FullMode { get; init; } = BoundedChannelFullMode.Wait;
}
