using System.Runtime.InteropServices;
using Evariops.IO.Rings.Interop;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Bench;

/// <summary>
/// The IOCP reference (iocp.* cases): the same "one thread owns its queue" model as a ring, built on classic overlapped I/O and a
/// private completion port (ReadFile/WriteFile x depth, completions reaped 64 at a time, no thread pool).
/// Tells whether a gain comes from the I/O ring itself or from the execution model.
/// </summary>
internal static unsafe class IocpBaseline
{
    private const int ErrorIoPending = 997;
    private const uint Infinite = 0xFFFFFFFF;
    private const byte FileSkipCompletionPortOnSuccess = 1;

    [StructLayout(LayoutKind.Sequential)]
    private struct Overlapped
    {
        public nuint Internal;
        public nuint InternalHigh;
        public uint Offset;
        public uint OffsetHigh;
        public nint Event;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct OverlappedEntry
    {
        public nuint CompletionKey;
        public Overlapped* Overlapped;
        public nuint Internal;
        public uint BytesTransferred;
    }

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern nint CreateIoCompletionPort(SafeFileHandle file, nint existingPort, nuint key, uint threads);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern int ReadFile(SafeFileHandle file, byte* buffer, uint bytes, uint* read, Overlapped* overlapped);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern int WriteFile(SafeFileHandle file, byte* buffer, uint bytes, uint* written, Overlapped* overlapped);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern int GetQueuedCompletionStatusEx(nint port, OverlappedEntry* entries, uint count, uint* removed, uint milliseconds, int alertable);

    /// <summary>Runs <paramref name="threads"/> threads, each with its own handle, port and <paramref name="depth"/> operations in flight.</summary>
    public static long Run(string path, bool write, int threads, int depth, long[] offsets, Func<bool> expired)
    {
        long total = 0;
        var workers = new Thread[threads];
        for (int t = 0; t < threads; t++)
        {
            int id = t;
            workers[t] = new Thread(() => Interlocked.Add(ref total, Worker(path, write, id, threads, depth, offsets, expired))) { IsBackground = true };
        }

        foreach (Thread w in workers)
            w.Start();
        foreach (Thread w in workers)
            w.Join();
        return total;
    }

    private static long Worker(string path, bool write, int id, int threads, int depth, long[] offsets, Func<bool> expired)
    {
        using SafeFileHandle handle = Native.CreateFileW(path, write ? Native.GENERIC_WRITE : Native.GENERIC_READ, 3, 0, 3,
            Native.FILE_FLAG_OVERLAPPED | Native.FILE_FLAG_NO_BUFFERING, 0);
        if (handle.IsInvalid)
            throw new IOException($"open failed: {Marshal.GetLastPInvokeError()}");
        nint port = CreateIoCompletionPort(handle, 0, 0, 1);
        BenchNative.SetFileCompletionNotificationModes(handle, FileSkipCompletionPortOnSuccess | BenchNative.FILE_SKIP_SET_EVENT_ON_HANDLE);

        const int Block = 4096;
        byte* slab = (byte*)NativeMemory.AlignedAlloc((nuint)(depth * Block), 4096);
        var overlapped = (Overlapped*)NativeMemory.AlignedAlloc((nuint)(depth * sizeof(Overlapped)), 64);
        var issuedOffset = new long[depth];
        var entries = stackalloc OverlappedEntry[64];
        var completedInline = new Stack<int>();
        int stride = offsets.Length / threads;
        int start = id * stride, cursor = 0;
        long done = 0;
        int outstanding = 0;

        try
        {
            for (int i = 0; i < depth; i++)
                Issue(i);

            while (outstanding > 0)
            {
                while (completedInline.TryPop(out int i))
                    Complete(i);
                if (outstanding == 0)
                    break;
                uint removed;
                if (GetQueuedCompletionStatusEx(port, entries, 64, &removed, Infinite, 0) == 0)
                    throw new IOException($"GQCS failed: {Marshal.GetLastPInvokeError()}");
                for (uint k = 0; k < removed; k++)
                {
                    if ((int)entries[k].Internal != 0)
                        throw new IOException($"I/O failed: 0x{entries[k].Internal:X}");
                    Complete((int)(entries[k].Overlapped - overlapped));
                }
            }
        }
        finally
        {
            Native.CloseHandle(port);
            NativeMemory.AlignedFree(slab);
            NativeMemory.AlignedFree(overlapped);
        }

        return done;

        void Complete(int i)
        {
            outstanding--;
            done++;
            if (!write && MemoryMarshal.Read<long>(new ReadOnlySpan<byte>(slab + i * Block, 8)) != issuedOffset[i])
                throw new InvalidDataException($"Unexpected data at offset {issuedOffset[i]}");
            if (!expired())
                Issue(i);
        }

        void Issue(int i)
        {
            long offset = offsets[start + cursor];
            cursor = cursor + 1 == stride ? 0 : cursor + 1;
            issuedOffset[i] = offset;
            byte* buffer = slab + i * Block;
            if (write)
                *(long*)buffer = offset;
            Overlapped* o = overlapped + i;
            *o = default;
            o->Offset = (uint)offset;
            o->OffsetHigh = (uint)(offset >> 32);
            outstanding++;
            int ok = write ? WriteFile(handle, buffer, Block, null, o) : ReadFile(handle, buffer, Block, null, o);
            if (ok != 0)
            {
                completedInline.Push(i); // completed synchronously: no packet is queued (skip-on-success)
                return;
            }

            int error = Marshal.GetLastPInvokeError();
            if (error != ErrorIoPending)
                throw new IOException($"{(write ? "WriteFile" : "ReadFile")} failed: {error}");
        }
    }
}
