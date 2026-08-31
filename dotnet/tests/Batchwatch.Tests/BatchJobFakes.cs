using System;
using System.Collections.Generic;
using System.Threading.Tasks;

namespace Batchwatch.Tests;

/// <summary>
/// A monotonic clock we advance ourselves - Sleep moves it forward. The job
/// reads time only through its Clock / Sleep seams, so a test that owns both owns
/// the whole schedule with no real time passing (card #179 DoD 1).
/// </summary>
public sealed class FakeClock
{
    public double T;

    /// <summary>Every interval the loop actually slept.</summary>
    public List<double> Sleeps { get; } = new();

    public double Now() => T;

    public Task Sleep(double s)
    {
        Sleeps.Add(s);
        T += s;
        return Task.CompletedTask;
    }
}

/// <summary>
/// A handle that turns terminal after a fixed number of POLLS. Unlike wall-clock
/// completion, it completes on the Nth <c>look</c>, so with a fake clock we can
/// say "the batch finishes after 6 polls" and count exactly how many requests a
/// real provider would have seen. Carries a <c>Status</c> property and a
/// <c>Cancel()</c> method, so the default duck-typed poll/cancel hooks work
/// against it with no wiring.
/// </summary>
public sealed class SteppingBatch
{
    public string Id { get; } = "batch_test_poll";
    private int _polls;
    private readonly int _doneAfter;
    private readonly string _final;
    public bool Cancelled { get; private set; }

    public SteppingBatch(int doneAfter, string finalStatus = "completed")
    {
        _doneAfter = doneAfter;
        _final = finalStatus;
    }

    public string Status
    {
        get
        {
            if (Cancelled)
            {
                return "cancelled";
            }
            return _polls >= _doneAfter ? _final : "in_progress";
        }
    }

    /// <summary>
    /// The default poll hook reads Status; count the reads so a test can say
    /// "finish on the Nth look".
    /// </summary>
    public bool Poll()
    {
        _polls++;
        return BatchJobProbe.DefaultPoll(this);
    }

    public void Cancel() => Cancelled = true;
}

/// <summary>
/// A plain provider batch handle carrying only <c>Status</c> and <c>Cancel()</c>,
/// for the tests that prove the default duck-typed hooks work with no wiring.
/// </summary>
public sealed class DummyHandle
{
    public string Id { get; } = "batch_partial";
    public string Status { get; set; }
    public bool Cancelled { get; private set; }

    public DummyHandle(string status = "completed") => Status = status;

    public void Cancel() => Cancelled = true;
}

/// <summary>
/// Reaches the internal duck-typed default hooks so a fake can call the same
/// classifier the SDK uses. The hooks are internal (InternalsVisibleTo), and the
/// test project already sees them; this is just a named door.
/// </summary>
internal static class BatchJobProbe
{
    public static bool DefaultPoll(object handle) => BatchJob.DefaultPoll(handle);
}
