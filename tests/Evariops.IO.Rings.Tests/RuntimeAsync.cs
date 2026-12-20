namespace Evariops.IO.Rings.Tests;

/// <summary>
/// Tests that need the box the compiler makes for an async method (its key in the table of methods handed over, its
/// name in the reports), or the internal inline mode: skipped when the tests are compiled with runtime async
/// (-p:RuntimeAsync=true, .NET 11), where the runtime implements async methods and does not describe its continuations.
/// docs/rings/guide.md, "Runtime async"; FaultyCodeTests keeps the guard that flips the day a runtime names them.
/// </summary>
internal static class RuntimeAsync
{
#if RUNTIME_ASYNC && NET11_0_OR_GREATER
    public const string NoBoxes = "Runtime async: no state machine box, so no method key and no method name (docs/rings/guide.md, Runtime async).";
#else
    public const string? NoBoxes = null;
#endif
}
