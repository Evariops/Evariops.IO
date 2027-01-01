#pragma warning disable CA2012 // the subject of some of these tests

namespace Evariops.IO.Rings.Tests;

/// <summary>A writer, a stream and a scan serve one caller at a time: a second call is told so, where it can be caught, and the first goes on. Before, it took the place of the first, which waited for good, without a word.</summary>
public sealed class OneAtATimeTests : IAsyncLifetime
{
    private readonly string _path = Path.Combine(AppContext.BaseDirectory, "one-" + Guid.NewGuid().ToString("N"));
    private readonly byte[] _content = new byte[3 << 20];
    private readonly ManualResetEventSlim _answers = new(); // not disposed of: the ring may still be on its way to it, or back
    private RingPool _pool = null!;
    private RingFile _file = null!;

    public Task InitializeAsync()
    {
        new Random(6).NextBytes(_content);
        File.WriteAllBytes(_path, _content);
        _pool = new RingPool(new RingPoolOptions { Rings = 1 });
        _file = RingFile.Open(_path, FileMode.Open, FileAccess.ReadWrite, buffered: true, pool: _pool);
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        _answers.Set();
        _file.Dispose();
        await _pool.DisposeAsync();
        File.Delete(_path);
    }

    private sealed class Held(ManualResetEventSlim until) : RingWorkItem
    {
        public override void Execute() => until.Wait();
    }

    /// <summary>The device does not answer until it is told.</summary>
    private void Hold() => _pool.Rings[0].Post(new Held(_answers));

    /// <summary>Of a call that waits and of <paramref name="then"/>, this one is refused, and the other ends once the device answers.</summary>
    private async Task OneIsTold(Func<Task> first, params Func<Task>[] then)
    {
        Task waits = first();
        Assert.False(waits.IsCompleted);
        foreach (Func<Task> second in then)
            await Assert.ThrowsAsync<InvalidOperationException>(second).WaitAsync(Eventually.Guard);
        Assert.False(waits.IsCompleted);
        _answers.Set();
        await waits.WaitAsync(Eventually.Guard);
    }

    [Fact]
    public async Task Of_two_writes_at_once_the_second_is_told()
    {
        var other = new byte[6 * 4096];
        new Random(7).NextBytes(other);
        RingWriter writer = _file.CreateWriter(0, parallelism: 1, bufferCount: 2, bufferSize: 4096);
        Hold();
        await writer.WriteAsync(other.AsMemory(0, 2 * 4096));
        await OneIsTold(async () => await writer.WriteAsync(other.AsMemory(2 * 4096)), async () => await writer.WriteAsync(new byte[10]), async () => await writer.FlushAsync(), async () => await writer.CompleteAsync());
        await writer.CompleteAsync();
        await writer.DisposeAsync();
        _file.Dispose(); // Windows lets nobody else open it before
        Assert.Equal(other, (await File.ReadAllBytesAsync(_path))[..other.Length]);
    }

    [Fact]
    public async Task Of_two_reads_of_a_stream_at_once_the_second_is_told()
    {
        RingStream stream = _file.CreateReadStream();
        var back = new byte[_content.Length];
        Hold();
        await OneIsTold(async () => await stream.ReadExactlyAsync(back), async () => _ = await stream.ReadAsync(new byte[10]), async () => await stream.CopyToAsync(Stream.Null), async () => await stream.DisposeAsync(), () =>
        {
            stream.Position = 5;
            return Task.CompletedTask;
        });
        Assert.Equal(_content, back);
        stream.Position = 100;
        await stream.ReadExactlyAsync(back.AsMemory(100));
        Assert.Equal(_content, back);
        await stream.DisposeAsync();
    }

    [Fact]
    public async Task Of_two_moves_of_a_scan_at_once_the_second_is_told()
    {
        IAsyncEnumerator<IoBlock> scan = _file.ScanAsync().GetAsyncEnumerator();
        var back = new MemoryStream();
        Hold();
        await OneIsTold(async () => Assert.True(await scan.MoveNextAsync()), async () => await scan.MoveNextAsync(), async () => await scan.DisposeAsync());
        do
            back.Write(scan.Current.Memory.Span);
        while (await scan.MoveNextAsync());
        Assert.Equal(_content, back.ToArray());
        await scan.DisposeAsync();
    }

    /// <summary>One that nobody awaits is let go, as ever: a writer whose flush was dropped goes on.</summary>
    [Fact]
    public async Task A_wait_that_nobody_awaits_holds_nobody()
    {
        RingWriter writer = _file.CreateWriter(0, parallelism: 1, bufferCount: 2, bufferSize: 4096);
        Hold();
        await writer.WriteAsync(_content.AsMemory(0, 2 * 4096));
        _ = writer.FlushAsync();
        _ = writer.FlushAsync();
        Task writing = writer.WriteAsync(_content.AsMemory(2 * 4096, 4096)).AsTask();
        _answers.Set();
        await writing.WaitAsync(Eventually.Guard);
        await writer.DisposeAsync();
        _file.Dispose();
        Assert.Equal(_content, await File.ReadAllBytesAsync(_path));
    }

    private sealed class Posts : SynchronizationContext
    {
        public int Times;

        public override void Post(SendOrPostCallback d, object? state)
        {
            Interlocked.Increment(ref Times);
            ThreadPool.UnsafeQueueUserWorkItem(static s => s.d(s.state), (d, state), preferLocal: false); // which flows nothing by itself
        }
    }

    /// <summary>Who registers a callback by hand flows its context with it, whichever way that goes on. It was lost on the way to a context or a scheduler.</summary>
    [Theory]
    [InlineData("nowhere")]
    [InlineData("a context")]
    [InlineData("a scheduler")]
    public async Task What_a_caller_flows_comes_with_its_callback(string to)
    {
        var local = new AsyncLocal<string?>();
        var seen = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var posts = new Posts();
        Hold();
        TaskScheduler scheduler = to == "a scheduler" ? new ConcurrentExclusiveSchedulerPair().ExclusiveScheduler : TaskScheduler.Default;
        await Task.Factory.StartNew(() =>
        {
            SynchronizationContext? before = SynchronizationContext.Current;
            if (to == "a context")
                SynchronizationContext.SetSynchronizationContext(posts);
            try
            {
                local.Value = "its own";
                System.Runtime.CompilerServices.ValueTaskAwaiter<int> reading = _file.ReadAsync(0, new byte[10]).GetAwaiter();
                reading.OnCompleted(() => seen.SetResult(local.Value));
            }
            finally
            {
                SynchronizationContext.SetSynchronizationContext(before);
            }
        }, CancellationToken.None, TaskCreationOptions.None, scheduler);
        _answers.Set();
        Assert.Equal("its own", await seen.Task.WaitAsync(Eventually.Guard));
        Assert.Equal(to == "a context" ? 1 : 0, posts.Times);
    }
}
