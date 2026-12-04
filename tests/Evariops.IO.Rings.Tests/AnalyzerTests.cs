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
    [InlineData("pool.Run(async () => { await file.FlushAsync(); }).Wait();", "Wait")]
    [InlineData("stream.DisposeAsync().AsTask().GetAwaiter().GetResult();", "GetResult")]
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
    [InlineData("var pending = file.ReadAsync(0, memory).AsTask(); await pending.ConfigureAwait(false); int n = pending.Result;")]
    [InlineData("var pending = file.ReadAsync(0, memory); int n = pending.IsCompletedSuccessfully ? pending.Result : await pending;")]
    [InlineData("var pending = file.ReadAsync(0, memory).AsTask(); if (pending.IsCompleted) { int n = pending.GetAwaiter().GetResult(); }")]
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

    private static async Task<ImmutableArray<Diagnostic>> Analyze(string statements)
    {
        string source = $$"""
            using System;
            using System.IO;
            using System.Threading.Tasks;
            using Evariops.IO.Rings;

            static class Consumer
            {
                static async Task Use(RingFile file, RingPool pool, RingStream stream, Memory<byte> memory, Memory<byte> other)
                {
                    {{statements}}
                    await Task.Yield();
                }
            }
            """;
        CSharpCompilation compilation = CSharpCompilation.Create(
            "Consumer",
            [CSharpSyntaxTree.ParseText(source)],
            s_references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        // A case that does not compile would prove nothing
        Assert.DoesNotContain(compilation.GetDiagnostics(), d => d.Severity == DiagnosticSeverity.Error);
        return await compilation.WithAnalyzers([new AsyncOnlyAnalyzer()]).GetAnalyzerDiagnosticsAsync();
    }
}
