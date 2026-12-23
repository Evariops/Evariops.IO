using System.Diagnostics;

namespace Evariops.IO.Rings;

// The ring's alarms (RingAlarm): a binary heap by time, that only the ring thread touches. Each turn of the loop runs the
// ones due; a sleep ends at the time of the next one at the latest. An alarm cancelled on the ring leaves the heap at once;
// one cancelled from another thread stays until its time comes, or until it reaches the top when the ring is about to sleep.
internal sealed partial class RingThread
{
    private RingAlarm[] _alarms = [];
    private int _alarmCount;

    private static readonly double s_nanosecondsPerTick = 1e9 / Stopwatch.Frequency;

    /// <summary>Ring thread: arms <paramref name="alarm"/>.</summary>
    internal void Arm(RingAlarm alarm)
    {
        if (_alarmCount == _alarms.Length)
            Array.Resize(ref _alarms, Math.Max(8, _alarmCount * 2));
        SiftUp(_alarmCount++, alarm);
    }

    /// <summary>Ring thread: <paramref name="alarm"/>, cancelled, leaves the heap if it is still there.</summary>
    internal void Disarm(RingAlarm alarm)
    {
        int i = alarm.HeapIndex;
        if ((uint)i < (uint)_alarmCount && _alarms[i] == alarm)
            RemoveAlarmAt(i);
    }

    /// <summary>Ring thread: runs the alarms whose time has come; true when one ran.</summary>
    private bool FireAlarms()
    {
        long now = Stopwatch.GetTimestamp();
        bool ran = false;
        while (_alarmCount > 0 && _alarms[0].Deadline <= now)
            ran |= RemoveAlarmAt(0).Fire(this);
        return ran;
    }

    /// <summary>Ring thread: an alarm waits to be run.</summary>
    private bool AlarmDue => _alarms[0].Deadline <= Stopwatch.GetTimestamp();

    /// <summary>Ring thread, about to sleep: how long until the next alarm still armed, 0 if it is due, long.MaxValue without one.</summary>
    private long NanosecondsToAlarm(long now)
    {
        while (_alarmCount > 0 && _alarms[0].IsCancelled)
            RemoveAlarmAt(0);
        if (_alarmCount == 0)
            return long.MaxValue;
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
            if (i > 0 && last.Deadline < _alarms[(i - 1) >> 1].Deadline)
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
            if (above.Deadline <= alarm.Deadline)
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
            if (child + 1 < _alarmCount && _alarms[child + 1].Deadline < _alarms[child].Deadline)
                child++;
            RingAlarm below = _alarms[child];
            if (alarm.Deadline <= below.Deadline)
                break;
            _alarms[i] = below;
            below.HeapIndex = i;
            i = child;
        }

        _alarms[i] = alarm;
        alarm.HeapIndex = i;
    }
}
