namespace Evariops.IO.Rings.Tests;

/// <summary>A test on a small file system that is frozen and thawed without end, as for snapshots of its volume: it needs a machine of its own (tools/ci/kernel.sh), and is skipped anywhere else.</summary>
public sealed class FrozenDiskFactAttribute : FactAttribute
{
    /// <summary>Where it is mounted.</summary>
    public static string? Root { get; } = Environment.GetEnvironmentVariable("EVARIOPS_IO_FROZEN_DISK");

    public FrozenDiskFactAttribute()
    {
        if (Root is not { Length: > 0 })
            Skip = "No small disk, frozen again and again (EVARIOPS_IO_FROZEN_DISK, tools/ci/kernel.sh)";
    }
}

/// <summary>What a system does to a whole file system: it holds all that writes to it until it is thawed, and it has no more room.</summary>
[Collection("Alone")]
public sealed class FrozenDiskTests : IDisposable
{
    private readonly string _dir = Path.Combine(FrozenDiskFactAttribute.Root ?? "", "files-" + Guid.NewGuid().ToString("N"));

    public FrozenDiskTests()
    {
        if (FrozenDiskFactAttribute.Root is { Length: > 0 })
            Directory.CreateDirectory(_dir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_dir))
            Directory.Delete(_dir, recursive: true);
    }

    // A ring that made its file longer, or cut it, by a call of its own waited for the thaw, and the thaw for the writes that this ring had under way for the others: for good on Linux 6.18, at the second freeze
    [FrozenDiskFact]
    public async Task Writers_end_though_their_file_system_is_frozen_again_and_again()
    {
        const int Each = 3 << 20, Times = 10;
        var content = new byte[Each * Times];
        new Random(3).NextBytes(content);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Buffers = 0 });
        long until = Environment.TickCount64 + 10_000;
        int written = 0;
        await Task.WhenAll(Enumerable.Range(0, 4).Select(writer => pool.Run(async () =>
        {
            for (int round = 0; round == 0 || Environment.TickCount64 < until; round++)
            {
                string path = Path.Combine(_dir, $"{writer}-{round}");
                using (RingFile file = await Task.Run(() => RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite, pool: pool)))
                {
                    for (int at = 0; at < content.Length; at += Each) // each makes the file longer as it begins, and cuts it as it ends
                    {
                        await using RingWriter next = file.CreateWriter(at);
                        await next.WriteAsync(content.AsMemory(at, Each));
                        await next.CompleteAsync();
                    }

                    Assert.Equal(content.Length, file.Length);
                }

                await Task.Run(() => // these calls wait for the thaw
                {
                    Assert.True(content.AsSpan().SequenceEqual(File.ReadAllBytes(path)));
                    File.Delete(path);
                });
                Interlocked.Increment(ref written);
            }
        }))).WaitAsync(TimeSpan.FromSeconds(60));
        Assert.True(written >= 4);
    }

    // The zeros filled the disk, for everybody, and the answer was that this is not available
    [FrozenDiskFact]
    public void A_file_made_longer_than_its_disk_stays_as_it_was_and_says_why()
    {
        string path = Path.Combine(_dir, "long");
        var content = new byte[1 << 20];
        new Random(4).NextBytes(content);
        File.WriteAllBytes(path, content);
        var disk = new DriveInfo(FrozenDiskFactAttribute.Root!);
        long free = disk.AvailableFreeSpace;
        using (RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite))
        {
            IOException full = Assert.Throws<IOException>(() => file.TrySetValidLength(disk.TotalSize * 2));
            Assert.Contains("No space left", full.Message, StringComparison.Ordinal);
            Assert.Equal(content.Length, file.Length);
            Assert.InRange(free - disk.AvailableFreeSpace, -(8L << 20), 8L << 20);
            Assert.True(file.TrySetValidLength(4 << 20)); // and one that it has room for
            Assert.Equal(4 << 20, file.Length);
        }

        Assert.True(content.AsSpan().SequenceEqual(File.ReadAllBytes(path).AsSpan(0, content.Length)));
    }
}
