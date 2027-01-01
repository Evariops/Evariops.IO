using System.Collections.Immutable;
using Evariops.IO.Rings.Analyzers;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// The analyzer shipped in the package: EVA1001 (a thread blocked on an operation) and EVA1002 (synchronous use
/// of a RingStream). Each case is the body of a consumer method, compiled against the library.
/// </summary>
public class AnalyzerTests
{
    [Theory]
    [InlineData("int n = file.ReadAsync(0, memory).Result;", "Result")]
    [InlineData("int n = file.ReadAsync(0, memory).GetAwaiter().GetResult();", "GetResult")]
    [InlineData("int n = file.ReadAsync(0, memory).AsTask().Result;", "Result")]
    [InlineData("int n = file.ReadAsync(0, memory).AsTask().GetAwaiter().GetResult();", "GetResult")]
    [InlineData("int n = file.ReadAsync(0, memory).ConfigureAwait(false).GetAwaiter().GetResult();", "GetResult")]
    [InlineData("file.FlushAsync().AsTask().Wait();", "Wait")]
    [InlineData("file.FlushAsync().AsTask().Wait(1000);", "Wait")]
    [InlineData("var pending = file.ReadAsync(0, memory).AsTask(); int n = pending.Result;", "Result")]
    [InlineData("var first = file.ReadAsync(0, memory); var task = first.AsTask(); task.Wait();", "Wait")]
    [InlineData("Task.WaitAll(file.ReadAsync(0, memory).AsTask(), Task.CompletedTask);", "WaitAll")]
    [InlineData("Task.WhenAll(file.ReadAsync(0, memory).AsTask(), file.FlushAsync().AsTask()).Wait();", "Wait")]
    [InlineData("var a = file.ReadAsync(0, memory).AsTask(); var b = file.FlushAsync().AsTask(); Task.WhenAll(a, b).GetAwaiter().GetResult();", "GetResult")]
    // awaiting any of them says nothing of the others, nor does a variable nobody awaits
    [InlineData("var a = file.ReadAsync(0, memory).AsTask(); Task first = Task.WhenAny(a, Task.Delay(1)); await first; int n = a.Result;", "Result")]
    [InlineData("var a = file.ReadAsync(0, memory).AsTask(); Task both = Task.WhenAll(a, Task.Delay(1)); int n = a.Result;", "Result")]
    [InlineData("pool.Run(async () => { await file.FlushAsync(); }).Wait();", "Wait")]
    [InlineData("stream.DisposeAsync().AsTask().GetAwaiter().GetResult();", "GetResult")]
    // the continuation of a task says nothing of another one, nor does that of the first of several to end
    [InlineData("var a = file.ReadAsync(0, memory).AsTask(); var b = file.ReadAsync(4096, other).AsTask(); await b.ContinueWith(_ => a.Result, TaskScheduler.Default);", "Result")]
    [InlineData("var a = file.ReadAsync(0, memory).AsTask(); await Task.WhenAny(a, Task.Delay(1)).ContinueWith(_ => a.Result, TaskScheduler.Default);", "Result")]
    [InlineData("var a = file.ReadAsync(0, memory).AsTask(); await Task.Run(() => a.Result);", "Result")]
    // the connections of Evariops.IO.Rings.Network, and their pipes, which are .NET's
    [InlineData("var next = listener.AcceptAsync().AsTask().Result;", "Result")]
    [InlineData("connection.Input.ReadAsync().AsTask().Wait();", "Wait")]
    [InlineData("var pending = connection.Output.FlushAsync(); var flushed = pending.GetAwaiter().GetResult();", "GetResult")]
    // ring code's own methods: a RingTask is the library's, blocking on it holds a ring as well
    [InlineData("static async RingTask<int> Read(RingFile f, Memory<byte> m) => await f.ReadAsync(0, m); int n = Read(file, memory).GetAwaiter().GetResult();", "GetResult")]
    [InlineData("static async RingTask<int> Read(RingFile f, Memory<byte> m) => await f.ReadAsync(0, m); int n = Read(file, memory).AsValueTask().Result;", "Result")]
    public async Task Blocking_on_an_operation_is_reported(string statements, string member)
    {
        Diagnostic diagnostic = Assert.Single(await Analyze(statements));
        Assert.Equal(AsyncOnlyAnalyzer.BlockingId, diagnostic.Id);
        Assert.Equal(DiagnosticSeverity.Error, diagnostic.Severity);
        Assert.Contains($"'{member}'", diagnostic.GetMessage());
    }

    [Theory]
    [InlineData("int n = await file.ReadAsync(0, memory);")]
    [InlineData("await file.FlushAsync().ConfigureAwait(false);")]
    // the result of a task that was awaited, alone or with others, is there: reading it does not block
    [InlineData("var a = file.ReadAsync(0, memory).AsTask(); var b = file.ReadAsync(4096, other).AsTask(); await Task.WhenAll(a, b); int n = a.Result + b.Result;")]
    [InlineData("var a = file.ReadAsync(0, memory).AsTask(); var b = file.ReadAsync(4096, other).AsTask(); Task both = Task.WhenAll(a, b); await both; int n = a.Result + b.Result;")]
    [InlineData("var a = file.ReadAsync(0, memory).AsTask(); Task all; all = Task.WhenAll(a, Task.Delay(1)); await all.ConfigureAwait(false); int n = a.Result;")]
    [InlineData("var pending = file.ReadAsync(0, memory); var task = pending.AsTask(); await task; int n = pending.Result;")]
    [InlineData("var pending = file.ReadAsync(0, memory).AsTask(); await pending.ConfigureAwait(false); int n = pending.Result;")]
    [InlineData("var pending = file.ReadAsync(0, memory); int n = pending.IsCompletedSuccessfully ? pending.Result : await pending;")]
    [InlineData("var pending = file.ReadAsync(0, memory).AsTask(); if (pending.IsCompleted) { int n = pending.GetAwaiter().GetResult(); }")]
    [InlineData("static async RingTask<int> Read(RingFile f, Memory<byte> m) => await f.ReadAsync(0, m); int n = await Read(file, memory);")]
    [InlineData("static async RingTask<int> Read(RingFile f, Memory<byte> m) => await f.ReadAsync(0, m); var pending = Read(file, memory); int n = pending.IsCompleted ? pending.GetAwaiter().GetResult() : await pending;")]
    // a continuation runs once its task has completed
    [InlineData("var a = file.ReadAsync(0, memory).AsTask(); await a.ContinueWith(_ => a.Result, TaskScheduler.Default);")]
    [InlineData("var a = file.ReadAsync(0, memory).AsTask(); await a.ContinueWith(done => done.Result, TaskScheduler.Default);")]
    [InlineData("var a = file.ReadAsync(0, memory); var task = a.AsTask(); _ = task.ContinueWith(_ => { if (task.IsFaulted) return 0; return a.Result; }, TaskScheduler.Default);")]
    [InlineData("var a = file.ReadAsync(0, memory).AsTask(); var b = file.ReadAsync(4096, other).AsTask(); _ = Task.WhenAll(a, b).ContinueWith(_ => a.Result + b.Result, TaskScheduler.Default);")]
    [InlineData("var a = file.ReadAsync(0, memory).AsTask(); var b = file.ReadAsync(4096, other).AsTask(); _ = Task.Factory.ContinueWhenAll(new[] { a, b }, _ => a.Result + b.Result);")]
    [InlineData("var awaiter = file.ReadAsync(0, memory).GetAwaiter(); awaiter.OnCompleted(() => { int n = awaiter.GetResult(); });")]
    [InlineData("var awaiter = file.ReadAsync(0, memory).ConfigureAwait(false).GetAwaiter(); awaiter.UnsafeOnCompleted(Done); void Done() { int n = awaiter.GetResult(); }")]
    [InlineData("var next = await listener.AcceptAsync(); var read = await connection.Input.ReadAsync(); connection.Input.AdvanceTo(read.Buffer.End);")]
    [InlineData("if (connection.Input.TryRead(out var read)) connection.Input.AdvanceTo(read.Buffer.End);")]
    [InlineData("var pipe = new System.IO.Pipelines.Pipe(); pipe.Reader.ReadAsync().AsTask().Wait();")] // of somebody else
    // tasks that are not operations of the library
    [InlineData("int n = Task.Run(() => 1).Result;")]
    [InlineData("var foreign = Task.FromResult(1); foreign.Wait(); int n = foreign.GetAwaiter().GetResult();")]
    [InlineData("Task.WaitAll(Task.CompletedTask, Task.Delay(1));")]
    // a stream used the asynchronous way
    [InlineData("await using RingStream owned = file.CreateReadStream(); int n = await owned.ReadAsync(memory);")]
    [InlineData("await using (RingStream owned = file.CreateReadStream()) { await owned.CopyToAsync(Stream.Null); }")]
    [InlineData("await stream.FlushAsync(); stream.Flush(); await stream.DisposeAsync();")]
    [InlineData("using var foreign = new MemoryStream(); foreign.Write(new byte[16]); foreign.Close();")]
    public async Task Awaited_operations_and_foreign_tasks_are_not_reported(string statements) =>
        Assert.Empty(await Analyze(statements));

    [Theory]
    [InlineData("using RingStream owned = file.CreateReadStream();", "using")]
    [InlineData("using (RingStream owned = file.CreateReadStream()) { }", "using")]
    [InlineData("using Stream owned = file.CreateReadStream();", "using")]
    [InlineData("using (stream) { }", "using")]
    [InlineData("stream.Dispose();", "Dispose")]
    [InlineData("stream.Close();", "Close")]
    [InlineData("int n = stream.Read(new byte[16], 0, 16);", "Read")]
    [InlineData("int n = stream.ReadByte();", "ReadByte")]
    [InlineData("stream.Write(new byte[16]);", "Write")]
    [InlineData("stream.CopyTo(Stream.Null);", "CopyTo")]
    public async Task Synchronous_use_of_a_stream_is_reported(string statements, string member)
    {
        Diagnostic diagnostic = Assert.Single(await Analyze(statements));
        Assert.Equal(AsyncOnlyAnalyzer.SynchronousStreamId, diagnostic.Id);
        Assert.Equal(DiagnosticSeverity.Error, diagnostic.Severity);
        Assert.Contains($"'{member}'", diagnostic.GetMessage());
    }

    [Theory]
    [InlineData("await pool.Run(async () => { System.Threading.Thread.Sleep(10); await file.FlushAsync(); });", "Sleep")]
    [InlineData("await pool.Run(async () => { await file.FlushAsync(); Task.Delay(10).Wait(); });", "Wait")]
    [InlineData("await pool.Run(async () => { int n = Task.Run(() => 1).Result; await file.FlushAsync(); });", "Result")]
    [InlineData("await pool.Run(async () => { Task.Delay(1).GetAwaiter().GetResult(); await file.FlushAsync(); });", "GetResult")]
    [InlineData("await pool.Run(async () => { byte[] data = File.ReadAllBytes(\"x\"); await file.FlushAsync(); });", "ReadAllBytes")]
    [InlineData("await pool.Run(async () => { File.Delete(\"x\"); await file.FlushAsync(); });", "Delete")]
    [InlineData("await pool.Run(async () => { using RingFile other = RingFile.Open(\"x\"); await other.FlushAsync(); });", "Open")]
    [InlineData("await pool.Run(async () => { file.SetLength(1); await file.FlushAsync(); });", "SetLength")]
    [InlineData("await pool.Run(async () => { file.TrySetValidLength(1); await file.FlushAsync(); });", "TrySetValidLength")]
    [InlineData("using var gate = new System.Threading.ManualResetEventSlim(); await pool.Run(async () => { gate.Wait(); await file.FlushAsync(); });", "Wait")]
    [InlineData("var gate = new object(); await pool.Run(async () => { lock (gate) { } await file.FlushAsync(); });", "lock")]
    [InlineData("var gate = new System.Threading.Lock(); await pool.Run(async () => { lock (gate) { } await file.FlushAsync(); });", "lock")]
    [InlineData("var gate = new System.Threading.Lock(); await pool.Run(async () => { gate.Enter(); gate.Exit(); await file.FlushAsync(); });", "Enter")]
    [InlineData("var gate = new System.Threading.Lock(); await pool.Run(async () => { using (gate.EnterScope()) { } await file.FlushAsync(); });", "EnterScope")]
    [InlineData("var gate = new System.Threading.Lock(); await pool.Run(async () => { if (gate.TryEnter(100)) gate.Exit(); await file.FlushAsync(); });", "TryEnter")]
    [InlineData("var gate = new System.Threading.ReaderWriterLockSlim(); await pool.Run(async () => { gate.EnterReadLock(); gate.ExitReadLock(); await file.FlushAsync(); });", "EnterReadLock")]
    [InlineData("var gate = new System.Threading.ReaderWriterLockSlim(); await pool.Run(async () => { if (gate.TryEnterWriteLock(100)) gate.ExitWriteLock(); await file.FlushAsync(); });", "TryEnterWriteLock")]
    [InlineData("await pool.Run(async () => { using var copy = new MemoryStream(); using FileStream target = File.Create(\"x\"); copy.CopyTo(target); await file.FlushAsync(); });", "CopyTo")]
    [InlineData("async ValueTask Body() { await file.FlushAsync(); System.Threading.Thread.Sleep(1); } await pool.Run(Body);", "Sleep")]
    [InlineData("async ValueTask Body() { await file.FlushAsync(); System.Threading.Thread.Sleep(1); } await pool.Run(() => Body());", "Sleep")]
    public async Task A_blocking_call_in_code_that_lives_on_a_ring_is_reported(string statements, string member)
    {
        Diagnostic diagnostic = Assert.Single(await Analyze(statements));
        Assert.Equal(AsyncOnlyAnalyzer.BlockingRingCodeId, diagnostic.Id);
        Assert.Equal(DiagnosticSeverity.Warning, diagnostic.Severity);
        Assert.Contains($"'{member}'", diagnostic.GetMessage());
    }

    [Theory]
    [InlineData("await pool.Run(async () => { await Task.Delay(10); await file.FlushAsync(); });")]
    [InlineData("System.Threading.Thread.Sleep(1); await pool.Run(async () => { await file.FlushAsync(); });")] // outside the ring code
    [InlineData("await pool.Run(async () => { _ = Task.Run(() => System.Threading.Thread.Sleep(10)); await file.FlushAsync(); });")] // runs elsewhere
    [InlineData("await pool.Run(async () => { var pending = Task.Run(() => 1); await pending; int n = pending.Result; });")] // awaited first
    [InlineData("async ValueTask Elsewhere() { System.Threading.Thread.Sleep(1); await Task.Yield(); } await Elsewhere();")] // not given to Run
    [InlineData("var gate = new object(); lock (gate) { } await pool.Run(async () => { await file.FlushAsync(); });")] // outside the ring code
    // what takes a lock only if it is free, and a stream over memory, block nobody
    [InlineData("var gate = new System.Threading.Lock(); await pool.Run(async () => { if (gate.TryEnter()) gate.Exit(); await file.FlushAsync(); });")]
    [InlineData("var gate = new System.Threading.SemaphoreSlim(1); await pool.Run(async () => { if (gate.Wait(0)) gate.Release(); await file.FlushAsync(); });")]
    [InlineData("var gate = new System.Threading.ReaderWriterLockSlim(); await pool.Run(async () => { if (gate.TryEnterReadLock(TimeSpan.Zero)) gate.ExitReadLock(); await file.FlushAsync(); });")]
    [InlineData("await pool.Run(async () => { using var copy = new MemoryStream(); copy.Write(new byte[16]); copy.WriteByte(1); copy.ReadExactly(new byte[0]); copy.CopyTo(new MemoryStream()); await file.FlushAsync(); });")]
    [InlineData("await pool.Run(async () => { string text = await File.ReadAllTextAsync(\"x\"); await File.WriteAllTextAsync(\"y\", text); await file.FlushAsync(); });")]
    [InlineData("file.SetLength(1); RingFile.Open(\"x\").Dispose(); await pool.Run(async () => { await file.FlushAsync(); });")] // outside the ring code
    public async Task Code_that_does_not_block_a_ring_is_not_reported(string statements) =>
        Assert.Empty(await Analyze(statements));

    [Fact]
    public async Task Blocking_on_an_operation_in_ring_code_is_reported_once_as_a_blocked_operation()
    {
        Diagnostic diagnostic = Assert.Single(await Analyze("await pool.Run(async () => { file.FlushAsync().AsTask().Wait(); await Task.Yield(); });"));
        Assert.Equal(AsyncOnlyAnalyzer.BlockingId, diagnostic.Id);
    }

    [Fact]
    public async Task A_compilation_without_the_library_is_left_alone()
    {
        CSharpCompilation compilation = CSharpCompilation.Create(
            "NoLibrary",
            [CSharpSyntaxTree.ParseText("class C { int M() => System.Threading.Tasks.Task.FromResult(1).Result; }")],
            s_references.Where(r => !string.Equals(Path.GetFileName(r.Display), "Evariops.IO.Rings.dll", StringComparison.OrdinalIgnoreCase)),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        Assert.DoesNotContain(compilation.GetDiagnostics(), d => d.Severity == DiagnosticSeverity.Error);
        Assert.Empty(await compilation.WithAnalyzers([new AsyncOnlyAnalyzer()]).GetAnalyzerDiagnosticsAsync());
    }

    // The assemblies this test process runs on: the runtime and the library under test
    private static readonly ImmutableArray<MetadataReference> s_references =
    [
        .. ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries)
            .Append(typeof(RingFile).Assembly.Location)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .Select(path => (MetadataReference)MetadataReference.CreateFromFile(path)),
    ];

    /// <summary>As much of Evariops.IO.Rings.Network as the rules look at: this project does without that library.</summary>
    private static readonly MetadataReference s_network = Network();

    private static MetadataReference Network()
    {
        const string Source = """
            namespace Evariops.IO.Rings.Network;

            public interface IRingConnection : System.IO.Pipelines.IDuplexPipe;

            public interface IRingListener
            {
                System.Threading.Tasks.ValueTask<IRingConnection?> AcceptAsync();
            }
            """;
        var compilation = CSharpCompilation.Create("Evariops.IO.Rings.Network", [CSharpSyntaxTree.ParseText(Source)], s_references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));
        var assembly = new MemoryStream();
        Assert.True(compilation.Emit(assembly).Success);
        assembly.Position = 0;
        return MetadataReference.CreateFromStream(assembly);
    }

    private static async Task<ImmutableArray<Diagnostic>> Analyze(string statements)
    {
        string source = $$"""
            using System;
            using System.IO;
            using System.Threading.Tasks;
            using Evariops.IO.Rings;
            using Evariops.IO.Rings.Network;

            static class Consumer
            {
                static async Task Use(RingFile file, RingPool pool, RingStream stream, Memory<byte> memory, Memory<byte> other, IRingListener listener, IRingConnection connection)
                {
                    {{statements}}
                    await Task.Yield();
                }
            }
            """;
        CSharpCompilation compilation = CSharpCompilation.Create(
            "Consumer",
            [CSharpSyntaxTree.ParseText(source)],
            [.. s_references, s_network],
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        // A case that does not compile would prove nothing
        Assert.DoesNotContain(compilation.GetDiagnostics(), d => d.Severity == DiagnosticSeverity.Error);
        return await compilation.WithAnalyzers([new AsyncOnlyAnalyzer()]).GetAnalyzerDiagnosticsAsync();
    }
}
