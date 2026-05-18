using Rymote.Synapse.Persistence;
using Rymote.Synapse.Persistence.File.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Persistence.File;

public class LockFileTests
{
    [Fact]
    public void Acquire_OnEmptyDirectory_Succeeds()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        using LockFile lockFile = LockFile.Acquire(tempDirectory.Path);
        lockFile.ShouldNotBeNull();
    }

    [Fact]
    public void Acquire_WhenAlreadyHeld_ThrowsLogStorageException()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        using LockFile firstHolder = LockFile.Acquire(tempDirectory.Path);

        Should.Throw<LogStorageException>(() => LockFile.Acquire(tempDirectory.Path));
    }

    [Fact]
    public void Release_AllowsReAcquisition()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        LockFile firstHolder = LockFile.Acquire(tempDirectory.Path);
        firstHolder.Dispose();

        using LockFile secondHolder = LockFile.Acquire(tempDirectory.Path);
        secondHolder.ShouldNotBeNull();
    }
}
