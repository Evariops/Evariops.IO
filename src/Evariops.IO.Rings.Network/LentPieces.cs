using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using Evariops.IO.Rings.Interop;

namespace Evariops.IO.Rings.Network;

/// <summary>
/// Arrays of the application that the collector leaves where they are, for the kernel reads them there. Kept with the <see cref="Block"/> that says where, from one write to the next: to make a handle and to free it costs
/// as much as to copy a kilobyte, and to have it hold another array costs nothing.
/// </summary>
internal sealed class HeldArrays
{
    private PinnedGCHandle<byte[]?>[] _handles = new PinnedGCHandle<byte[]?>[1];
    private int _made, _used;
    private byte[]? _last, _other; // the two that were held last: the heads of many frames are in one array, and what they carry in another

    /// <summary>The address of <paramref name="array"/>, which stays there until <see cref="LetGo"/>.</summary>
    public unsafe nint Hold(byte[] array)
    {
        if (array != _last)
        {
            if (array == _other)
                _other = _last;
            else
                Take(array);
            _last = array;
        }

        return (nint)Unsafe.AsPointer(ref MemoryMarshal.GetArrayDataReference(array));
    }

    private void Take(byte[] array)
    {
        if (_used == _made)
        {
            if (_made == _handles.Length)
                Array.Resize(ref _handles, _made * 2);
            _handles[_made] = new PinnedGCHandle<byte[]?>(array);
            _made++;
        }
        else
        {
            _handles[_used].Target = array;
        }

        _used++;
        _other = _last;
    }

    /// <summary>Nobody reads them there any more.</summary>
    public void LetGo()
    {
        while (_used > 0)
            _handles[--_used].Target = null;
        _last = _other = null;
    }

    ~HeldArrays()
    {
        while (_made > 0)
            _handles[--_made].Dispose();
    }
}

/// <summary>Where several pieces of the application's memory are, as the kernel is told it: a call sends all of them, one behind the other.</summary>
[SupportedOSPlatform("linux")]
internal sealed unsafe class LentPieces
{
    /// <summary>The blocks that may leave with them, in front (<see cref="InFront"/>): the head of a response.</summary>
    public const int MostInFront = 8;

    /// <summary>IOV_MAX, less those.</summary>
    public const int Most = 1024 - MostInFront;

    private IoVec[] _vectors = [];
    private int _first, _end;

    public int Count => _end - _first;

    /// <summary>Makes room for <paramref name="pieces"/>, and has none.</summary>
    public void Begin(int pieces)
    {
        _first = _end = MostInFront;
        if (_vectors.Length < MostInFront + pieces)
            _vectors = GC.AllocateUninitializedArray<IoVec>((int)System.Numerics.BitOperations.RoundUpToPowerOf2((uint)(MostInFront + pieces)), pinned: true);
    }

    /// <summary>How many of them, from the first on, make <paramref name="most"/> bytes at most, and how many bytes: one at least.</summary>
    public int Within(long most, out int bytes)
    {
        int count = 0;
        bytes = 0;
        do
            bytes += (int)_vectors[_first + count++].iov_len;
        while (count < Count && bytes + (long)_vectors[_first + count].iov_len <= most);
        return count;
    }

    public void Add(nint address, int length) => _vectors[_end++] = new IoVec { iov_base = address, iov_len = (nuint)length };

    /// <summary>The sender: the kernel took that many bytes, and not all.</summary>
    public void Skip(int bytes)
    {
        while ((nuint)bytes >= _vectors[_first].iov_len)
            bytes -= (int)_vectors[_first++].iov_len;
        ref IoVec vector = ref _vectors[_first];
        vector.iov_base += bytes;
        vector.iov_len -= (nuint)bytes;
    }

    /// <summary>The sender: the vectors of all of them behind <paramref name="count"/> others, that are copied there.</summary>
    public IoVec* InFront(IoVec* others, int count)
    {
        Debug.Assert(count <= _first);
        var at = (IoVec*)Unsafe.AsPointer(ref MemoryMarshal.GetArrayDataReference(_vectors)) + _first - count; // pinned
        for (int i = 0; i < count; i++)
            at[i] = others[i];
        return at;
    }
}
