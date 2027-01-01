using System.Diagnostics;

namespace Evariops.IO.Rings;

// The ring's alarms (RingAlarm): a binary heap by time, that only the ring thread touches. Each turn of the loop runs the
// ones due; a sleep ends at the time of the next one at the latest. An alarm cancelled on the ring leaves the heap at once;
// one cancelled from another thread stays until its time comes, or until it reaches the top when the ring is about to sleep.
// One set again for later, as most are, stays where it was as well, and takes its new place when it reaches the top: a write.
internal sealed partial class RingThread
{
    /// <summary>Run in one turn at most: ten thousand that were due together held all the sockets of the ring until the last had run.</summary>
    private const int AlarmsPerTurn = 64;

    private RingAlarm[] _alarms = [];
    private int _alarmCount;

    private static readonly double s_nanosecondsPerTick = 1e9 / Stopwatch.Frequency;

    /// <summary>Ring thread: arms <paramref name="alarm"/>.</summary>
    internal void Arm(RingAlarm alarm)
    {
        alarm.Place = alarm.Deadline;
        if (_alarmCount == _alarms.Length)
            Array.Resize(ref _alarms, Math.Max(8, _alarmCount * 2));
        SiftUp(_alarmCount++, alarm);
    }

    /// <summary>Ring thread: <paramref name="alarm"/> has another deadline, whether it is armed or not.</summary>
    internal void ArmAgain(RingAlarm alarm)
    {
        if (!IsInHeap(alarm))
        {
            Arm(alarm);
        }
        else if (alarm.Deadline < alarm.Place)
        {
            alarm.Place = alarm.Deadline;
            SiftUp(alarm.HeapIndex, alarm);
        }
    }

    private bool IsInHeap(RingAlarm alarm) => (uint)alarm.HeapIndex < (uint)_alarmCount && _alarms[alarm.HeapIndex] == alarm;

    /// <summary>Ring thread: <paramref name="alarm"/>, cancelled, leaves the heap if it is still there.</summary>
    internal void Disarm(RingAlarm alarm)
    {
        if (IsInHeap(alarm))
            RemoveAlarmAt(alarm.HeapIndex);
    }

    /// <summary>Ring thread: runs the alarms whose time has come, so many of them at most; true when one ran.</summary>
    private bool FireAlarms()
    {
        long now = Stopwatch.GetTimestamp();
        bool ran = false;
        for (int left = AlarmsPerTurn; left > 0 && IsFirstDue(now); left--)
            ran |= RemoveAlarmAt(0).Fire(this);
        return ran;
    }

    /// <summary>Ring thread: whether the time of the first alarm has come. Those that were set again for later take their places.</summary>
    private bool IsFirstDue(long now)
    {
        while (_alarmCount > 0)
        {
            RingAlarm first = _alarms[0];
            if (first.Place > now)
                return false;
            if (first.Deadline <= now)
                return true;
            PutInItsPlace(first);
        }

        return false;
    }

    /// <summary>Ring thread: the first was set again for later.</summary>
    private void PutInItsPlace(RingAlarm first)
    {
        first.Place = first.Deadline;
        SiftDown(0, first);
    }

    /// <summary>Ring thread: an alarm waits to be run.</summary>
    private bool AlarmDue => IsFirstDue(Stopwatch.GetTimestamp());

    /// <summary>Ring thread, about to sleep: how long until the next alarm still armed, 0 if it is due, long.MaxValue without one.</summary>
    private long NanosecondsToAlarm(long now)
    {
        while (true)
        {
            if (_alarmCount == 0)
                return long.MaxValue;
            RingAlarm first = _alarms[0];
            if (first.IsCancelled)
                RemoveAlarmAt(0);
            else if (first.Deadline > first.Place)
                PutInItsPlace(first);
            else
                break;
        }

        long ticks = _alarms[0].Deadline - now;
        return ticks <= 0 ? 0 : (long)Math.Ceiling(ticks * s_nanosecondsPerTick);
    }

    /// <summary>Ring thread, leaving its loop: the alarms still armed never run, and keep nothing alive.</summary>
    private void DropAlarms()
    {
        Array.Clear(_alarms, 0, _alarmCount);
        _alarmCount = 0;
    }

    private RingAlarm RemoveAlarmAt(int i)
    {
        RingAlarm removed = _alarms[i];
        RingAlarm last = _alarms[--_alarmCount];
        _alarms[_alarmCount] = null!;
        removed.HeapIndex = -1;
        if (i < _alarmCount)
        {
            if (i > 0 && last.Place < _alarms[(i - 1) >> 1].Place)
                SiftUp(i, last);
            else
                SiftDown(i, last);
        }

        return removed;
    }

    private void SiftUp(int i, RingAlarm alarm)
    {
        while (i > 0)
        {
            int parent = (i - 1) >> 1;
            RingAlarm above = _alarms[parent];
            if (above.Place <= alarm.Place)
                break;
            _alarms[i] = above;
            above.HeapIndex = i;
            i = parent;
        }

        _alarms[i] = alarm;
        alarm.HeapIndex = i;
    }

    private void SiftDown(int i, RingAlarm alarm)
    {
        while (true)
        {
            int child = 2 * i + 1;
            if (child >= _alarmCount)
                break;
            if (child + 1 < _alarmCount && _alarms[child + 1].Place < _alarms[child].Place)
                child++;
            RingAlarm below = _alarms[child];
            if (alarm.Place <= below.Place)
                break;
            _alarms[i] = below;
            below.HeapIndex = i;
            i = child;
        }

        _alarms[i] = alarm;
        alarm.HeapIndex = i;
    }
}
