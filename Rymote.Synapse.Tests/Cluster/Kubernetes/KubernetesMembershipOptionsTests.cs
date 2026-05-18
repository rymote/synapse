using Rymote.Synapse.Cluster.Kubernetes;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster.Kubernetes;

public class KubernetesMembershipOptionsTests
{
    [Fact]
    public void Defaults_HaveExpectedValues()
    {
        KubernetesMembershipOptions options = new() { ServiceName = "my-service" };

        options.Namespace.ShouldBe("default");
        options.ServiceName.ShouldBe("my-service");
        options.Port.ShouldBe(8443);
        options.UseLocalKubeconfig.ShouldBeFalse();
        options.ReconnectInitialDelay.ShouldBe(TimeSpan.FromSeconds(1));
        options.ReconnectMaxDelay.ShouldBe(TimeSpan.FromSeconds(30));
        options.MaxReconnectAttempts.ShouldBe(100);
    }

    [Fact]
    public void Properties_CanBeOverridden()
    {
        KubernetesMembershipOptions options = new()
        {
            ServiceName = "synapse-headless",
            Namespace = "production",
            Port = 9443,
            UseLocalKubeconfig = true,
            ReconnectInitialDelay = TimeSpan.FromSeconds(2),
            ReconnectMaxDelay = TimeSpan.FromSeconds(60),
            MaxReconnectAttempts = 50
        };

        options.Namespace.ShouldBe("production");
        options.ServiceName.ShouldBe("synapse-headless");
        options.Port.ShouldBe(9443);
        options.UseLocalKubeconfig.ShouldBeTrue();
        options.ReconnectInitialDelay.ShouldBe(TimeSpan.FromSeconds(2));
        options.ReconnectMaxDelay.ShouldBe(TimeSpan.FromSeconds(60));
        options.MaxReconnectAttempts.ShouldBe(50);
    }
}
