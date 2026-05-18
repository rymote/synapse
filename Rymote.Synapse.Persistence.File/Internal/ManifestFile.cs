using System.Buffers.Binary;
using System.IO.Hashing;
using System.Text;

namespace Rymote.Synapse.Persistence.File.Internal;

internal static class ManifestFile
{
    private const int ManifestSize = 64;
    private const int CrcCoveredBytes = 32;
    private static readonly byte[] MagicBytes = Encoding.ASCII.GetBytes("SYNAPSE\0");
    private const ushort CurrentVersionMajor = 1;
    private const ushort CurrentVersionMinor = 0;

    public static Guid CreateIfMissing(string dataDirectory)
    {
        ArgumentException.ThrowIfNullOrEmpty(dataDirectory);
        Directory.CreateDirectory(dataDirectory);

        string path = Path.Combine(dataDirectory, "manifest.bin");
        if (System.IO.File.Exists(path))
        {
            return ReadAndValidate(path);
        }

        Guid instanceId = Guid.NewGuid();
        byte[] manifest = BuildManifest(instanceId);
        System.IO.File.WriteAllBytes(path, manifest);
        return instanceId;
    }

    private static Guid ReadAndValidate(string path)
    {
        byte[] bytes = System.IO.File.ReadAllBytes(path);
        if (bytes.Length != ManifestSize)
        {
            throw new LogStorageException(
                $"Manifest file '{path}' has unexpected size {bytes.Length} (expected {ManifestSize}).");
        }

        if (!bytes.AsSpan(0, 8).SequenceEqual(MagicBytes))
        {
            throw new LogStorageException($"Manifest file '{path}' has invalid magic bytes.");
        }

        ushort versionMajor = BinaryPrimitives.ReadUInt16BigEndian(bytes.AsSpan(8, 2));
        ushort versionMinor = BinaryPrimitives.ReadUInt16BigEndian(bytes.AsSpan(10, 2));

        uint declaredCrc = BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(32, 4));
        uint actualCrc = Crc32.HashToUInt32(bytes.AsSpan(0, CrcCoveredBytes));
        if (actualCrc != declaredCrc)
        {
            throw new LogStorageException(
                $"Manifest file '{path}' CRC mismatch: expected {declaredCrc:X8}, got {actualCrc:X8}.");
        }

        if (versionMajor != CurrentVersionMajor)
        {
            throw new LogStorageException(
                $"Manifest version mismatch: file is {versionMajor}.{versionMinor}, expected {CurrentVersionMajor}.{CurrentVersionMinor}.");
        }

        return new Guid(bytes.AsSpan(12, 16));
    }

    private static byte[] BuildManifest(Guid instanceId)
    {
        byte[] manifest = new byte[ManifestSize];
        MagicBytes.CopyTo(manifest.AsSpan(0, 8));
        BinaryPrimitives.WriteUInt16BigEndian(manifest.AsSpan(8, 2), CurrentVersionMajor);
        BinaryPrimitives.WriteUInt16BigEndian(manifest.AsSpan(10, 2), CurrentVersionMinor);
        instanceId.TryWriteBytes(manifest.AsSpan(12, 16));
        uint crc = Crc32.HashToUInt32(manifest.AsSpan(0, CrcCoveredBytes));
        BinaryPrimitives.WriteUInt32LittleEndian(manifest.AsSpan(32, 4), crc);
        return manifest;
    }
}
