namespace Rymote.Synapse;

using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Failure;

public class MessageTypeOptions
{
    public DispatchPolicy Dispatch { get; set; } = DispatchPolicy.Default;
    public IFailurePolicy? FailurePolicy { get; set; }
}
