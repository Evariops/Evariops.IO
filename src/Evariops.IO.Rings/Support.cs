using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

// Locals are not cleared on entry: every one is assigned before it is read (C# checks it), and native calls fill the
// structures passed to them. The hot methods cleared tens to hundreds of bytes of stack per call (a completion popped on
// Windows: 24 bytes for each one).
[module: SkipLocalsInit]

namespace Evariops.IO.Rings;

/// <summary>
/// An operation was refused because too many operations already wait for its ring
/// (<see cref="RingPoolOptions.QueueLimit"/>). Nothing was started: the caller can retry later, or shed the
/// request it was serving.
/// </summary>
public sealed class RingOverloadedException : IOException
{
    internal RingOverloadedException(int waiting, int limit)
        : base($"{waiting} operations already wait for this ring (QueueLimit: {limit}).")
    {
    }
}

/// <summary>An I/O operation that the kernel failed. <see cref="Exception.HResult"/> carries the error (a Windows HRESULT, or 0xA000xxxx for an errno of Linux or macOS).</summary>
public sealed class IoRingException : IOException
{
    /// <summary>Creates the exception for an operation at <paramref name="offset"/> that failed with <paramref name="hresult"/>.</summary>
    /// <param name="hresult">The error.</param>
    /// <param name="offset">Where, or -1.</param>
    /// <param name="lost">Whether the file may have lost writes that had completed, and makes nothing durable any more (<see cref="RingFile.FlushAsync(CancellationToken)"/>).</param>
    internal IoRingException(int hresult, long offset, bool lost = false)
        : base(Describe(hresult, offset) + (lost ? LostWrites : ""))
    {
        HResult = hresult;
        Offset = offset;
    }

    private const string LostWrites = " What was written to this file since its last flush that succeeded may be lost, and the system says so only once: nothing makes this RingFile durable any more. Open the file again and write that data again.";

    /// <summary>File offset of the failed operation, or -1 for ring-level failures.</summary>
    public long Offset { get; }

    private static string Describe(int hresult, long offset)
    {
        string reason = Interop.Linux.IsErrnoStatus(hresult)
            ? Interop.Linux.ErrorMessage(hresult & 0xFFFF)
            : Marshal.GetExceptionForHR(hresult)?.Message ?? "unknown error";
        return offset >= 0
            ? $"I/O ring operation at offset {offset} failed (0x{hresult:X8}): {reason}"
            : $"I/O ring call failed (0x{hresult:X8}): {reason}";
    }
}

/// <summary>
/// Memory for large I/O (scan chunks, writer buffers). On Linux a block of 2 MiB or more is aligned on 2 MiB and
/// asked to be backed by transparent huge pages (honoured in the usual "madvise" mode): a 4 MiB read then pins
/// 2 pages and maps 2 segments instead of 1,024.
/// </summary>
/// <remarks>
/// On Linux it is mapped for itself, and unmapped when freed. The allocator of glibc does that too for large blocks, until
/// the first of them is freed: it then keeps blocks up to that size, 32 MiB at most, in heaps that seldom shrink. A process
/// that scanned files in bursts stayed at 205 MiB for 43 MiB of buffers.
/// </remarks>
internal static class LargeBuffers
{
    private const nuint HugePage = 2 << 20;

    /// <param name="size">In bytes.</param>
    /// <param name="huge">From 2 MiB: in huge pages where the system allows it.</param>
    public static nint Allocate(nuint size, bool huge = true)
    {
        if (!OperatingSystem.IsLinux() || size < Mapped)
            return RawMemory.AlignedAlloc(size, 4096);
        if (size < HugePage || !huge)
            return Map(size);

        // Room to align it, the rest unmapped at once
        nuint length = Pages(size);
        nint room = Map(length + HugePage);
        nint memory = (nint)(((nuint)room + HugePage - 1) & ~(HugePage - 1));
        nuint before = (nuint)(memory - room);
        if (before > 0)
            Interop.Linux.munmap(room, before);
        Interop.Linux.munmap(memory + (nint)length, HugePage - before);
        Interop.Linux.madvise(memory, size & ~(HugePage - 1), Interop.Linux.MADV_HUGEPAGE);
        return memory;
    }

    /// <summary>Frees memory from <see cref="Allocate"/>, given its size; 0 is ignored.</summary>
    public static void Free(nint memory, nuint size)
    {
        if (!OperatingSystem.IsLinux() || size < Mapped)
            RawMemory.AlignedFree(memory);
        else if (memory != 0)
            Interop.Linux.munmap(memory, Pages(size));
    }

    private const nuint Mapped = 128 << 10; // below, the allocator's own heaps

    private static nuint Pages(nuint size) => (size + 4095) & ~(nuint)4095;

    private static nint Map(nuint size)
    {
        nint memory = Interop.Linux.mmap(0, Pages(size), Interop.Linux.PROT_READ | Interop.Linux.PROT_WRITE,
            Interop.Linux.MAP_PRIVATE | Interop.Linux.MAP_ANONYMOUS, -1, 0);
        return memory != Interop.Linux.MAP_FAILED ? memory : throw new OutOfMemoryException();
    }
}

/// <summary>
/// The one place where an address becomes memory: native allocations, spans over them, pins of them. The rest of the
/// library carries addresses as <see cref="nint"/>, the same machine word as a pointer, and never dereferences them.
/// Each method is one expression, inlined: the code generated is that of the pointer code it replaces.
/// </summary>
/// <remarks>
/// Nothing here checks an address: a span over memory that was freed, or over the wrong length, is still a bug. What
/// this buys is a short list of places to read when looking for one. Memory that the kernel reads or writes after the
/// call that handed it over must stay allocated until the operation completes (see the engines' Dispose).
/// </remarks>
internal static class RawMemory
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static nint AlignedAlloc(nuint size, nuint alignment)
    {
        unsafe { return (nint)NativeMemory.AlignedAlloc(size, alignment); }
    }

    /// <summary>Frees memory from <see cref="AlignedAlloc"/>; 0 is ignored.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void AlignedFree(nint address)
    {
        unsafe { NativeMemory.AlignedFree((void*)address); }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static nint AllocZeroed(nuint size)
    {
        unsafe { return (nint)NativeMemory.AllocZeroed(size); }
    }

    /// <summary>Frees memory from <see cref="AllocZeroed"/>; 0 is ignored.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void Free(nint address)
    {
        unsafe { NativeMemory.Free((void*)address); }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void Clear(nint address, nuint length)
    {
        unsafe { NativeMemory.Clear((void*)address, length); }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static Span<byte> Span(nint address, int length)
    {
        unsafe { return new Span<byte>((void*)address, length); }
    }

    /// <summary>The address a pin holds.</summary>
    /// <remarks>By ref, not in: MemoryHandle is not a readonly struct, and reading it through an in parameter copies it first.</remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static nint Address(ref MemoryHandle pin)
    {
        unsafe { return (nint)pin.Pointer; }
    }

    /// <summary>The address of the first element of an array allocated on the pinned heap (GC.AllocateArray with pinned: true): it never moves.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static nint AddressOfPinned<T>(T[] array) where T : unmanaged
    {
        unsafe { return (nint)Unsafe.AsPointer(ref MemoryMarshal.GetArrayDataReference(array)); }
    }

    /// <summary>A pin of native memory: nothing to release.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static MemoryHandle Pin(nint address)
    {
        unsafe { return new MemoryHandle((void*)address); }
    }

    /// <summary>A pin of native memory that <paramref name="holder"/> is told the end of.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static MemoryHandle Pin(nint address, IPinnable holder)
    {
        unsafe { return new MemoryHandle((void*)address, pinnable: holder); }
    }
}
