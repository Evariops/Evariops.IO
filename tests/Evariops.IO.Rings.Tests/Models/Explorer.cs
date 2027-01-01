using System.Numerics;
using System.Text;

namespace Evariops.IO.Rings.Tests.Models;

/// <summary>
/// Plays a protocol between threads in every order there is, one access to what they share at a time, and looks at each state it can be in: a test under stress sees the orders that the machine happens to take, and a race of a few
/// nanoseconds may wait for a year. What a thread writes is seen by the others after a while, as on a processor: until then it is in that thread's own queue, which an interlocked operation or a fence empties.
/// </summary>
/// <remarks>
/// The protocol is written anew here, step by step, beside the code that it stands for: a change there is to be made here too. Each has a version with a fault that the library had, or could have, which is to be found: a model that finds nothing may
/// be one that looks at nothing.
/// </remarks>
internal sealed class Explorer
{
    /// <summary>One step of the thread whose turn it is: one access to what is shared, at most, then where it goes on (<see cref="Machine.Pc"/>). What it did, for the story; null when it can do nothing as things are.</summary>
    internal delegate string? Step(Machine machine);

    private const int MostStates = 4_000_000;

    private readonly int _variables, _registers;
    private readonly Step[] _threads;
    private readonly Action<Machine> _begins;

    public Explorer(int variables, int registers, Action<Machine> begins, params Step[] threads) =>
        (_variables, _registers, _begins, _threads) = (variables, registers, begins, threads);

    /// <summary>What must be so in every state: what is wrong, or null.</summary>
    public Func<Machine, string?> Always { get; init; } = static _ => null;

    /// <summary>What must be so once no thread can do anything more.</summary>
    public Func<Machine, string?> AtTheEnd { get; init; } = static _ => null;

    public int States { get; private set; }

    /// <summary>The shortest story that ends badly; null when there is none.</summary>
    public string? FindFault()
    {
        var machine = new Machine(_threads.Length, _variables, _registers);
        _begins(machine);
        byte[] first = machine.Save();
        var from = new Dictionary<UInt128, UInt128> { [PrintOf(first)] = 0 }; // a print of each state, and that of the one before it: whole, they took a gigabyte
        var next = new Queue<byte[]>([first]);
        while (next.TryDequeue(out byte[]? state))
        {
            string? wrong = null;
            UInt128 here = PrintOf(state);
            bool goesOn = Follow(machine, state, _ =>
            {
                byte[] reached = machine.Save();
                if (!from.TryAdd(PrintOf(reached), here))
                    return true;
                wrong = machine.Wrong ?? Always(machine);
                if (wrong is not null)
                    wrong = Story(reached, wrong);
                next.Enqueue(reached);
                return wrong is null;
            });
            States = from.Count;
            Assert.True(States < MostStates, "Too many states: a smaller case is to be made");
            if (wrong is not null)
                return wrong;
            machine.Load(state);
            if (!goesOn && AtTheEnd(machine) is { } left)
                return Story(state, left);
        }

        return null;

        string Story(byte[] last, string end)
        {
            var prints = new List<UInt128>();
            for (UInt128 print = PrintOf(last); print != 0; print = from[print])
                prints.Add(print);
            prints.Reverse();
            var story = new StringBuilder(end);
            byte[] state = first;
            foreach (UInt128 print in prints.Skip(1)) // played again, for what each step did
            {
                byte[] before = state;
                Follow(machine, before, did =>
                {
                    byte[] reached = machine.Save();
                    if (PrintOf(reached) != print)
                        return true;
                    story.Append("\n  ").Append(machine.Me).Append(": ").Append(did);
                    state = reached;
                    return false;
                });
            }

            return story.ToString();
        }
    }

    /// <summary>All that can happen next: the machine is in each state in turn, and <paramref name="see"/> says whether to go on. False when nothing can.</summary>
    private bool Follow(Machine machine, byte[] state, Func<string, bool> see)
    {
        bool any = false;
        for (int thread = 0; thread < _threads.Length; thread++)
        {
            machine.Load(state);
            machine.Me = thread;
            if (machine.Publishes() is { } published)
            {
                any = true;
                if (!see(published))
                    return true;
            }

            int choices = 1;
            for (int choice = 0; choice < choices; choice++)
            {
                machine.Load(state);
                machine.Me = thread;
                if (machine.Pc == Machine.Done)
                    break;
                machine.Chosen = choice;
                machine.Choices = 1;
                string? did = _threads[thread](machine);
                choices = machine.Choices;
                if (did is null)
                    continue;
                any = true;
                if (!see(did))
                    return true;
            }
        }

        return any;
    }

    private static UInt128 PrintOf(ReadOnlySpan<byte> state)
    {
        ulong one = 0x9E3779B97F4A7C15, two = 0xC2B2AE3D27D4EB4F;
        foreach (byte value in state)
        {
            one = BitOperations.RotateLeft((one ^ value) * 0xFF51AFD7ED558CCD, 29);
            two = BitOperations.RotateLeft((two + value) * 0xC4CEB9FE1A85EC53, 31) ^ one;
        }

        return new UInt128(one, two);
    }
}

/// <summary>What the threads share, and where each of them is.</summary>
internal sealed class Machine(int threads, int variables, int registers)
{
    public const int Done = -1;

    private readonly int[] _memory = new int[variables], _pc = new int[threads];
    private readonly int[,] _registers = new int[threads, registers];
    private readonly List<(int At, int Value)>[] _written = [.. Enumerable.Range(0, threads).Select(static _ => new List<(int, int)>())];

    public int Me { get; set; }
    public int Chosen { get; set; }
    public int Choices { get; set; }

    /// <summary>A step says so when it finds what cannot be.</summary>
    public string? Wrong { get; set; }

    /// <summary>Where the thread goes on.</summary>
    public int Pc
    {
        get => _pc[Me];
        set => _pc[Me] = value;
    }

    /// <summary>What the thread has for itself.</summary>
    public ref int this[int register] => ref _registers[Me, register];

    public int RegisterOf(int thread, int register) => _registers[thread, register];

    public int PcOf(int thread) => _pc[thread];

    public void Begin(int thread, int pc) => _pc[thread] = pc;

    /// <summary>What there is, whoever looks (to begin, and to check).</summary>
    public int Peek(int at) => _memory[at];

    public void Poke(int at, int value) => _memory[at] = value;

    /// <summary>One of several things that may happen here: each is tried.</summary>
    public int Choose(int among)
    {
        Choices = among;
        return Chosen;
    }

    public int Read(int at)
    {
        List<(int At, int Value)> own = _written[Me];
        for (int i = own.Count - 1; i >= 0; i--)
        {
            if (own[i].At == at)
                return own[i].Value;
        }

        return _memory[at];
    }

    /// <summary>A write that the others see later, after those before it.</summary>
    public void Write(int at, int value) => _written[Me].Add((at, value));

    public void Fence()
    {
        foreach ((int at, int value) in _written[Me])
            _memory[at] = value;
        _written[Me].Clear();
    }

    public int Exchange(int at, int value)
    {
        Fence();
        (int before, _memory[at]) = (_memory[at], value);
        return before;
    }

    public int Add(int at, int value)
    {
        Fence();
        return _memory[at] += value;
    }

    /// <summary>What was there before.</summary>
    public int Or(int at, int bits)
    {
        Fence();
        int before = _memory[at];
        _memory[at] |= bits;
        return before;
    }

    public bool Swaps(int at, int from, int to)
    {
        Fence();
        if (_memory[at] != from)
            return false;
        _memory[at] = to;
        return true;
    }

    /// <summary>The oldest of what the thread wrote is seen by all from now on; null when there is none.</summary>
    public string? Publishes()
    {
        if (_written[Me].Count == 0)
            return null;
        (int at, int value) = _written[Me][0];
        _written[Me].RemoveAt(0);
        _memory[at] = value;
        return $"(what it wrote in {at} is seen: {value})";
    }

    private readonly List<byte> _saved = [];

    public byte[] Save()
    {
        _saved.Clear();
        foreach (int value in _memory)
            Add(value);
        for (int i = 0; i < _pc.Length; i++)
        {
            Add(_pc[i]);
            for (int j = 0; j < _registers.GetLength(1); j++)
                Add(_registers[i, j]);
            Add(_written[i].Count);
            foreach ((int at, int value) in _written[i])
            {
                Add(at);
                Add(value);
            }
        }

        return [.. _saved];

        void Add(int value) => _saved.Add(checked((byte)(value + 1)));
    }

    public void Load(byte[] state)
    {
        int next = 0;
        for (int i = 0; i < _memory.Length; i++)
            _memory[i] = Take();
        for (int i = 0; i < _pc.Length; i++)
        {
            _pc[i] = Take();
            for (int j = 0; j < _registers.GetLength(1); j++)
                _registers[i, j] = Take();
            _written[i].Clear();
            for (int count = Take(); count > 0; count--)
                _written[i].Add((Take(), Take()));
        }

        Wrong = null;

        int Take() => state[next++] - 1;
    }
}
