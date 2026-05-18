namespace Rymote.Synapse.Cluster;

public enum ClusterDispatchOutcome : byte
{
    Handled = 0,
    DeadLetteredLocally = 1,
    Dropped = 2
}
