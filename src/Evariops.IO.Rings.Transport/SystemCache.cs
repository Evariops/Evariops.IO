using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using Evariops.IO.Rings.Interop;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Transport;

/// <summary>
/// What the system's cache holds of a file: a thread that serves connections reads that itself, and leaves to a ring what a
/// disk must bring. A file system tells it by a read that refuses to wait. Those of a container's image (overlayfs) and of
/// memory (tmpfs) have no such read, and the calls that count the pages of a file lie to who does not own it, or do not see
/// through overlayfs. For their files, what was read lately is taken as there still. Nothing is taken for granted of the
/// others that do not tell (NFS, FUSE): a wrong guess would wait for a server, or a program, that may never answer.
/// </summary>
[SupportedOSPlatform("linux")]
internal static class SystemCache
{
    /// <summary>The system reads ahead, and forgets, by about that much: one byte tells for the others.</summary>
    private const int Window = 128 * 1024;

    /// <summary>
    /// How long what was read is taken as cached, from its last use on. A wrong guess (the system lacked memory meanwhile)
    /// costs one wait for the disk, on a thread that serves others.
    /// </summary>
    internal const int Seconds = 10;

    // One word per window: the first 40 bits of its hash, and the second it was last used in. The 13 bits that say its place
    // are in none of them. Two windows of the same place forget each other: the ring reads once more
    private const int Places = 8192;
    private const ulong TimeMask = (1 << 24) - 1;
    private static readonly ulong[] s_used = new ulong[Places];

    /// <summary>What <see cref="Identify"/> says of a file whose file system tells what is cached.</summary>
    public const ulong Tells = 1;

    /// <summary>What it says of one whose file system does not, and may wait for more than a disk of this machine.</summary>
    public const ulong Unknown = 2;

    /// <summary>How much of a piece of the file would be read, or sent, from its start on without waiting for a disk.</summary>
    public static int HeldFrom(SafeFileHandle file, ref ulong identity, long offset, int length)
    {
        if (identity == 0)
            Identify(file, ref identity);
        if (identity == Unknown)
            return 0;
        long end = offset + length;
        if (identity != Tells)
        {
            uint now = Now;
            for (long window = offset / Window; window * Window < end; window++)
            {
                if (!Uses(identity, window, now))
                    return (int)Math.Max(0, window * Window - offset);
            }

            return length;
        }

        // The first byte of each window; then the last one of what is held so far, which another read of the disk may bring
        long held = offset;
        while (held < end && HasByte(file, held))
            held += Window;
        held = Math.Min(held, end);
        while (held > offset && !HasByte(file, held - 1))
            held = Math.Max(offset, held - Window);
        return (int)(held - offset);
    }

    private static unsafe bool HasByte(SafeFileHandle file, long offset)
    {
        byte seen;
        return TryRead(file, (nint)(&seen), 1, offset) == 1;
    }

    /// <summary>Reads what is cached from there on: the bytes read, 0 at the end of the file, or -1 when a disk is to be waited for.</summary>
    public static unsafe int Read(SafeFileHandle file, ref ulong identity, Span<byte> memory, long offset)
    {
        fixed (byte* address = memory)
        {
            if (identity == 0)
            {
                int read = TryRead(file, (nint)address, memory.Length, offset); // which tells as well whether its file system says what is cached
                if (Tell(read, ref identity))
                    return read;
                IdentifyMute(file, ref identity);
            }

            return identity == Tells ? TryRead(file, (nint)address, memory.Length, offset)
                : HeldFrom(file, ref identity, offset, memory.Length) == memory.Length ? (int)RandomAccess.Read(file, memory, offset)
                : -1;
        }
    }

    /// <summary>A ring read that much: it is in the cache now.</summary>
    public static void WasRead(ulong identity, long offset, int length, bool isLast)
    {
        if (identity <= Unknown || length == 0)
            return;
        uint now = Now;
        for (long window = offset / Window, end = offset + length; window * Window < end; window++)
        {
            if (end >= (window + 1) * Window || isLast) // the system read ahead to the end of it by then
                Volatile.Write(ref Place(identity, window, now, out ulong used), used);
        }
    }

    private static uint Now => (uint)(Environment.TickCount64 / 1000);

    private static bool Uses(ulong identity, long window, uint now)
    {
        ref ulong place = ref Place(identity, window, now, out ulong used);
        ulong seen = Volatile.Read(ref place);
        if (seen == used)
            return true;
        if (((seen ^ used) & ~TimeMask) != 0 || ((used - seen) & TimeMask) > Seconds)
            return false;
        Volatile.Write(ref place, used);
        return true;
    }

    private static ref ulong Place(ulong identity, long window, uint now, out ulong used)
    {
        ulong hash = Mix(identity + (ulong)window * 0x9E3779B97F4A7C15);
        used = (hash & ~TimeMask) | (now & TimeMask);
        return ref s_used[hash % Places];
    }

    private static ulong Mix(ulong value) // SplitMix64
    {
        value = (value ^ (value >> 30)) * 0xBF58476D1CE4E5B9;
        value = (value ^ (value >> 27)) * 0x94D049BB133111EB;
        return value ^ (value >> 31);
    }

    /// <summary>Whether its file system tells what is cached; otherwise which file it is, whoever opens it.</summary>
    private static unsafe void Identify(SafeFileHandle file, ref ulong identity)
    {
        byte seen;
        if (!Tell(TryRead(file, (nint)(&seen), 1, 0), ref identity))
            IdentifyMute(file, ref identity);
    }

    /// <summary>What a first read that refuses to wait has shown: false when the file system has no such read, and the file is to be told from others by itself.</summary>
    private static bool Tell(int read, ref ulong identity)
    {
        if (read < 0 && Marshal.GetLastPInvokeError() == Linux.EOPNOTSUPP)
            return false;
        identity = Tells;
        return true;
    }

    private static void IdentifyMute(SafeFileHandle file, ref ulong identity)
    {
        bool held = false;
        file.DangerousAddRef(ref held);
        int descriptor = (int)file.DangerousGetHandle();
        statx_t stat = default;
        bool known = Linux.FileSystemOf(descriptor) is Linux.OVERLAYFS_SUPER_MAGIC or Linux.TMPFS_MAGIC
            && Linux.statx(descriptor, "", Linux.AT_EMPTY_PATH, Linux.STATX_INO, ref stat) == 0;
        file.DangerousRelease();
        identity = known ? Mix(stat.stx_ino ^ Mix(((ulong)stat.stx_dev_major << 32) | stat.stx_dev_minor)) | 4 : Unknown;
    }

    private static int TryRead(SafeFileHandle file, nint address, int length, long offset)
    {
        bool held = false;
        file.DangerousAddRef(ref held);
        int read = (int)Linux.ReadCached((int)file.DangerousGetHandle(), address, length, offset);
        file.DangerousRelease();
        return read;
    }
}
