namespace Rymote.Synapse.Tests.Core.TypeRegistry;

using global::Rymote.Synapse.TypeRegistry;
using Rymote.Synapse.Attributes;
using Shouldly;
using Xunit;

public class TypeRegistryTests
{
    [Fact]
    public void GetTypeName_ExplicitRegistration_Wins()
    {
        TypeRegistry registry = new();
        registry.Register(typeof(WithAttribute), "Override/v9");

        registry.GetTypeName(typeof(WithAttribute)).ShouldBe("Override/v9");
    }

    [Fact]
    public void GetTypeName_AttributePresent_UsesAttribute()
    {
        TypeRegistry registry = new();

        registry.GetTypeName(typeof(WithAttribute)).ShouldBe("Custom/v2");
    }

    [Fact]
    public void GetTypeName_NoAttribute_UsesConvention()
    {
        TypeRegistry registry = new();

        registry.GetTypeName(typeof(WithoutAttribute)).ShouldBe("WithoutAttribute/v1");
    }

    [Fact]
    public void ResolveType_AfterRegister_Roundtrips()
    {
        TypeRegistry registry = new();
        registry.Register(typeof(WithoutAttribute), "WithoutAttribute/v1");

        registry.ResolveType("WithoutAttribute/v1").ShouldBe(typeof(WithoutAttribute));
    }

    [Fact]
    public void TryResolveType_UnknownName_ReturnsFalse()
    {
        TypeRegistry registry = new();

        registry.TryResolveType("Unknown/v1", out Type? type).ShouldBeFalse();
        type.ShouldBeNull();
    }

    [Fact]
    public void GetTypeName_TouchingTypeAutoRegistersIt_ResolveSucceedsAfterwards()
    {
        TypeRegistry registry = new();

        registry.GetTypeName(typeof(WithoutAttribute)).ShouldBe("WithoutAttribute/v1");

        registry.ResolveType("WithoutAttribute/v1").ShouldBe(typeof(WithoutAttribute));
    }

    [Fact]
    public void Register_ConcurrentCallers_AlwaysLeavesRegistryConsistent()
    {
        TypeRegistry registry = new();
        int callerCount = 32;
        int registrationsPerCaller = 100;
        int totalRegistrations = callerCount * registrationsPerCaller;

        // Build 3200 distinct closed generic types using nested List<T> wrapping.
        // With N base types and nesting depths 1..D we get N*D unique types.
        // CoreLib exports well over 100 non-generic value types; D = ceil(3200/N) ≤ 32
        // for any N ≥ 100, which is well within CLR limits.
        // Collect value types that are actually usable as generic arguments.
        // Exclude byref-like types (e.g. ArgIterator, TypedReference), pointers,
        // and System.Void, which the CLR rejects as generic type arguments.
        Type[] baseTypes = typeof(object).Assembly.GetExportedTypes()
            .Where(candidateType =>
                candidateType.IsValueType
                && !candidateType.IsGenericType
                && !candidateType.IsByRefLike
                && !candidateType.IsPointer
                && candidateType != typeof(void))
            .ToArray();

        int nestingGroupSize = baseTypes.Length;
        nestingGroupSize.ShouldBeGreaterThan(0);

        Type openListDefinition = typeof(List<>);
        Type[] uniqueTypes = new Type[totalRegistrations];
        for (int flatIndex = 0; flatIndex < totalRegistrations; flatIndex++)
        {
            int nestingDepth = flatIndex / nestingGroupSize + 1;
            int baseIndex = flatIndex % nestingGroupSize;
            Type currentType = baseTypes[baseIndex];
            for (int depth = 0; depth < nestingDepth; depth++)
            {
                currentType = openListDefinition.MakeGenericType(currentType);
            }

            uniqueTypes[flatIndex] = currentType;
        }

        Parallel.For(0, callerCount, callerIndex =>
        {
            for (int registrationIndex = 0; registrationIndex < registrationsPerCaller; registrationIndex++)
            {
                Type runtimeType = uniqueTypes[callerIndex * registrationsPerCaller + registrationIndex];
                string wireName = $"Caller{callerIndex}/Reg{registrationIndex}/v1";
                registry.Register(runtimeType, wireName);
            }
        });

        for (int callerIndex = 0; callerIndex < callerCount; callerIndex++)
        {
            for (int registrationIndex = 0; registrationIndex < registrationsPerCaller; registrationIndex++)
            {
                Type runtimeType = uniqueTypes[callerIndex * registrationsPerCaller + registrationIndex];
                string expectedName = $"Caller{callerIndex}/Reg{registrationIndex}/v1";

                registry.GetTypeName(runtimeType).ShouldBe(expectedName);
                registry.ResolveType(expectedName).ShouldBe(runtimeType);
            }
        }
    }

    [SynapseMessage("Custom/v2")]
    public sealed record WithAttribute(int Value);

    public sealed record WithoutAttribute(int Value);
}
