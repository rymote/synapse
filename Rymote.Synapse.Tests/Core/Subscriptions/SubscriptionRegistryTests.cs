namespace Rymote.Synapse.Tests.Core.Subscriptions;

using global::Rymote.Synapse.Subscriptions;
using NSubstitute;
using global::Rymote.Synapse.Dispatch;
using Shouldly;
using Xunit;

public class SubscriptionRegistryTests
{
    [Fact]
    public void Register_StoresEntry()
    {
        SubscriptionRegistry registry = new();
        SubscriptionEntry entry = NewEntry();

        registry.Register(typeof(string), entry);

        registry.GetEntries(typeof(string)).ShouldContain(entry);
    }

    [Fact]
    public void GetEntries_ForUnregisteredType_ReturnsEmpty()
    {
        SubscriptionRegistry registry = new();

        registry.GetEntries(typeof(int)).ShouldBeEmpty();
    }

    [Fact]
    public void Remove_DropsEntry()
    {
        SubscriptionRegistry registry = new();
        SubscriptionEntry entry = NewEntry();
        registry.Register(typeof(string), entry);

        registry.Remove(typeof(string), entry).ShouldBeTrue();

        registry.GetEntries(typeof(string)).ShouldNotContain(entry);
    }

    [Fact]
    public void Register_MultipleEntries_PreservesRegistrationOrder()
    {
        SubscriptionRegistry registry = new();
        SubscriptionEntry first = NewEntry();
        SubscriptionEntry second = NewEntry();
        SubscriptionEntry third = NewEntry();

        registry.Register(typeof(string), first);
        registry.Register(typeof(string), second);
        registry.Register(typeof(string), third);

        registry.GetEntries(typeof(string)).ShouldBe([first, second, third]);
    }

    private static SubscriptionEntry NewEntry() => new()
    {
        Identifier = SubscriptionId.NewIdentity(),
        Policy = new DispatchPolicy.Synchronous(),
        Dispatcher = Substitute.For<ISubscriptionDispatcher>(),
        FailurePolicy = null
    };
}
