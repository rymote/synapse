namespace Rymote.Synapse.Tests.Abstractions;

using Shouldly;
using Xunit;

public class NodeIdentityTests
{
    [Fact]
    public void NewIdentity_ProducesDistinctValuesAcrossCalls()
    {
        NodeIdentity first = NodeIdentity.NewIdentity();
        NodeIdentity second = NodeIdentity.NewIdentity();

        first.Value.ShouldNotBe(Guid.Empty);
        second.Value.ShouldNotBe(Guid.Empty);
        first.ShouldNotBe(second);
    }

    [Fact]
    public void ToString_FormatsAsNakedGuid()
    {
        NodeIdentity identity = new(Guid.Parse("11112222-3333-4444-5555-666677778888"));

        identity.ToString().ShouldBe("11112222333344445555666677778888");
    }
}
