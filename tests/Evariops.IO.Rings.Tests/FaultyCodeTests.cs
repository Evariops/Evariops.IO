using System.Threading.Tasks.Sources;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// The key under which an async method is handed over after it held a ring (FaultyCode): whatever the compiler or the
/// runtime makes of the method, its continuation must have one, or the protection does nothing and the reports lose the
/// method's name.
/// </summary>
public sealed class FaultyCodeTests
{
    /// <summary>A value-task source that records the state its awaiter registers, and completes when told.</summary>
    private sealed class Recording : IValueTaskSource<int>
    {
        private ManualResetValueTaskSourceCore<int> _core;
        public object? State;

        public int GetResult(short token) => _core.GetResult(token);

        public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
        {
            State = state;
            _core.OnCompleted(continuation, state, token, flags);
        }

        public ValueTask<int> Task => new(this, _core.Version);

        public void Complete() => _core.SetResult(1);
    }

    private static async Task<int> AwaitsTheLibrary(Recording source) => await source.Task + 1;

    [Fact]
    public async Task The_continuation_of_an_async_method_has_a_key()
    {
        var source = new Recording();
        Task<int> method = AwaitsTheLibrary(source);
        Assert.NotNull(source.State);
        Type? key = FaultyCode.KeyOf(source.State);
        source.Complete();
        Assert.Equal(2, await method);
#if RUNTIME_ASYNC && NET11_0_OR_GREATER
        // Runtime async (.NET 11, opt-in): the state is the runtime's task (one type per result type, for every method),
        // and the runtime refuses to describe its continuations: no key, the ring backs off instead (the guard flips the day
        // a runtime names the method)
        Assert.True(key is null, $"a key under runtime async: {key}");
#else
        Assert.True(key is not null, $"no key for a continuation whose state is {source.State!.GetType()}");
#endif
    }

    [Fact]
    public async Task Two_invocations_of_a_method_share_its_key_and_another_method_has_another()
    {
        var first = new Recording();
        var second = new Recording();
        var other = new Recording();
        Task<int> a = AwaitsTheLibrary(first);
        Task<int> b = AwaitsTheLibrary(second);
        Task<int> c = OtherMethod(other);
        Type? keyA = FaultyCode.KeyOf(first.State), keyB = FaultyCode.KeyOf(second.State), keyC = FaultyCode.KeyOf(other.State);
        first.Complete();
        second.Complete();
        other.Complete();
        await Task.WhenAll(a, b, c);
#if RUNTIME_ASYNC && NET11_0_OR_GREATER
        Assert.Null(keyA); // see above
#else
        Assert.NotNull(keyA);
        Assert.Equal(keyA, keyB);
        Assert.NotEqual(keyA, keyC);
#endif

        static async Task<int> OtherMethod(Recording source) => await source.Task * 3;
    }
}
