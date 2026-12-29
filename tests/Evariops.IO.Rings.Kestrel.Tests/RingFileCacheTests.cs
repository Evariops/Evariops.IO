using System.Text;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>What it gives is what the disk has, whatever happened to the file (<see cref="RingFileCache"/>).</summary>
[Collection("Alone")] // they keep processors busy: beside them, the tests of requests that block failed once in seven runs of the suite, on four
public sealed class RingFileCacheTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("ring-file-cache-").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private string NewFile(string name, byte[] contents)
    {
        string path = Path.Combine(_directory, name);
        File.WriteAllBytes(path, contents);
        return path;
    }

    private static byte[]? Read(RingFileCache cache, string path) =>
        cache.TryRead(Encoding.UTF8.GetBytes(path), out ReadOnlyMemory<byte> contents) ? contents.ToArray() : null;

    /// <summary>Once the file has been left alone for long enough to be kept.</summary>
    private static async Task Settle() => await Task.Delay(250);

    [RingsFact]
    public async Task A_file_left_alone_is_read_once()
    {
        byte[] bytes = Wire.Bytes(50_000);
        string path = NewFile("a", bytes);
        await Settle();
        var cache = new RingFileCache();
        Assert.True(cache.TryRead(Encoding.UTF8.GetBytes(path), out ReadOnlyMemory<byte> first));
        Assert.True(cache.TryRead(Encoding.UTF8.GetBytes(path), out ReadOnlyMemory<byte> second));
        Wire.Same(bytes, first.ToArray());
        Assert.True(first.Span == second.Span); // the same memory
        Assert.Equal(bytes.Length, cache.HeldBytes);
    }

    // The same length, and the times put back: only the inode, or the time of the change itself, tells
    [RingsTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_answer_after_a_change_has_the_new_bytes(bool replaced)
    {
        byte[] before = Wire.Bytes(1000, seed: 1), after = Wire.Bytes(1000, seed: 2);
        string path = NewFile("a", before);
        DateTime written = File.GetLastWriteTimeUtc(path);
        await Settle();
        var cache = new RingFileCache();
        Wire.Same(before, Read(cache, path)!);
        Assert.True(cache.TryRead(Encoding.UTF8.GetBytes(path), out ReadOnlyMemory<byte> held));
        if (replaced)
        {
            string other = NewFile("b", after);
            File.SetLastWriteTimeUtc(other, written);
            File.Move(other, path, overwrite: true);
        }
        else
        {
            File.WriteAllBytes(path, after);
            File.SetLastWriteTimeUtc(path, written);
        }

        Wire.Same(after, Read(cache, path)!);
        Wire.Same(before, held.ToArray()); // a response that is being sent goes on as it began
    }

    // Written again and again within one step of the clock that files are dated with, a file looks the same
    [RingsFact]
    public void A_file_that_keeps_changing_is_never_given_as_it_was()
    {
        var cache = new RingFileCache();
        string path = Path.Combine(_directory, "a");
        for (int i = 0; i < 2000; i++)
        {
            byte[] bytes = Encoding.ASCII.GetBytes($"{i:D8}");
            File.WriteAllBytes(path, bytes);
            Assert.Equal(bytes, Read(cache, path));
        }
    }

    [RingsFact]
    public async Task What_is_no_file_is_not_given()
    {
        var cache = new RingFileCache(mostPerFile: 1000);
        string path = NewFile("a", Wire.Bytes(10)), large = NewFile("large", Wire.Bytes(1001)), empty = NewFile("empty", []);
        await Settle();
        Assert.NotNull(Read(cache, path));
        Assert.Empty(Read(cache, empty)!);
        Assert.Null(Read(cache, large));
        Assert.Null(Read(cache, _directory));
        Assert.Null(Read(cache, path + "/b"));
        Assert.Null(Read(cache, path + "\0b")); // the kernel would stop there
        Assert.Null(Read(cache, ""));
        Assert.Null(Read(cache, "/" + new string('a', 10_000)));
        File.Delete(path);
        Assert.Null(Read(cache, path));
    }

    [RingsFact]
    public async Task It_holds_no_more_than_it_may()
    {
        const int Size = 10_000;
        string[] paths = [.. Enumerable.Range(0, 20).Select(i => NewFile($"{i}", Wire.Bytes(Size, seed: i)))];
        await Settle();
        var cache = new RingFileCache(capacity: 5 * Size);
        for (int round = 0; round < 3; round++)
        {
            for (int i = 0; i < paths.Length; i++)
            {
                Wire.Same(Wire.Bytes(Size, seed: i), Read(cache, paths[i])!);
                Assert.InRange(cache.HeldBytes, 0, 5 * Size);
            }
        }
    }

    // Many threads, over files that share the places of the table, while one of them is replaced
    [RingsFact]
    public async Task Several_threads_read_while_a_file_is_replaced()
    {
        const int Files = 50, Size = 4096;
        string[] paths = [.. Enumerable.Range(0, Files).Select(i => NewFile($"{i}", [.. Enumerable.Repeat((byte)i, Size)]))];
        await Settle();
        var cache = new RingFileCache(capacity: 30 * Size);
        using var over = new CancellationTokenSource(TimeSpan.FromSeconds(1));
        // Threads of their own: the pool's are needed elsewhere
        static Task Apart(Action code) => Task.Factory.StartNew(code, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        Task replacing = Apart(() =>
        {
            for (byte value = 100; !over.IsCancellationRequested; value = (byte)(value == 200 ? 100 : value + 1))
                File.Move(NewFile("next", [.. Enumerable.Repeat(value, Size)]), paths[0], overwrite: true);
        });
        await Task.WhenAll(Enumerable.Range(0, 4).Select(t => Apart(() =>
        {
            for (int i = t; !over.IsCancellationRequested; i = (i + 1) % Files)
            {
                byte[] bytes = Read(cache, paths[i])!;
                Assert.Equal(Size, bytes.Length);
                Assert.True(bytes.AsSpan().IndexOfAnyExcept(bytes[0]) < 0, "Bytes of two files");
                if (i != 0)
                    Assert.Equal(i, bytes[0]);
            }
        })).Append(replacing)).WaitAsync(Served.Guard);
    }
}
