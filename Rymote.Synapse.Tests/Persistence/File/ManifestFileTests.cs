using Rymote.Synapse.Persistence;
using Rymote.Synapse.Persistence.File.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Persistence.File;

public class ManifestFileTests
{
    [Fact]
    public void CreateIfMissing_NewDirectory_WritesManifestWithCurrentVersion()
    {
        using FileMessageLogTempDirectory tempDirectory = new();

        Guid instanceId = ManifestFile.CreateIfMissing(tempDirectory.Path);

        instanceId.ShouldNotBe(Guid.Empty);
        System.IO.File.Exists(System.IO.Path.Combine(tempDirectory.Path, "manifest.bin")).ShouldBeTrue();
    }

    [Fact]
    public void CreateIfMissing_ExistingValidManifest_ReturnsExistingInstanceId()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        Guid firstInstance = ManifestFile.CreateIfMissing(tempDirectory.Path);
        Guid secondInstance = ManifestFile.CreateIfMissing(tempDirectory.Path);

        secondInstance.ShouldBe(firstInstance);
    }

    [Fact]
    public void CreateIfMissing_VersionMismatch_ThrowsLogStorageException()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        ManifestFile.CreateIfMissing(tempDirectory.Path);

        string manifestPath = System.IO.Path.Combine(tempDirectory.Path, "manifest.bin");
        byte[] bytes = System.IO.File.ReadAllBytes(manifestPath);
        bytes[8] = 0xFF;
        System.IO.File.WriteAllBytes(manifestPath, bytes);

        Should.Throw<LogStorageException>(() => ManifestFile.CreateIfMissing(tempDirectory.Path));
    }

    [Fact]
    public void CreateIfMissing_CorruptManifest_ThrowsLogStorageException()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        string manifestPath = System.IO.Path.Combine(tempDirectory.Path, "manifest.bin");
        System.IO.File.WriteAllBytes(manifestPath, new byte[] { 1, 2, 3, 4, 5 });

        Should.Throw<LogStorageException>(() => ManifestFile.CreateIfMissing(tempDirectory.Path));
    }
}
