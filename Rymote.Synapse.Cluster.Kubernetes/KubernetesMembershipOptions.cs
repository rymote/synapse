namespace Rymote.Synapse.Cluster.Kubernetes;

public sealed class KubernetesMembershipOptions
{
    public string Namespace { get; set; } = "default";
    public required string ServiceName { get; set; }
    public int Port { get; set; } = 8443;
    public bool UseLocalKubeconfig { get; set; }
    public TimeSpan ReconnectInitialDelay { get; set; } = TimeSpan.FromSeconds(1);
    public TimeSpan ReconnectMaxDelay { get; set; } = TimeSpan.FromSeconds(30);
    public int MaxReconnectAttempts { get; set; } = 100;
}
