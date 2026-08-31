using System;
using System.Collections;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace Batchwatch;

/// <summary>
/// The high-level batch job - the client does the annoying parts (#178 deadline
/// guard, #179 poll loop, #180 partial completion).
/// </summary>
/// <remarks>
/// <para>
/// The epic's core promise is <i>"we take the callable, never the payload"</i>.
/// Every other batchwatch surface answers a question and hands the decision back
/// to you; this one carries it out. You hand us two callables - the batch-create
/// and the synchronous fallback - and we run them, watch the deadline, poll the
/// batch, and give you a result. We never see or construct the provider payload:
/// there is no field for it, by construction, exactly as with
/// <see cref="Tracking"/>.
/// </para>
/// <example>
/// <code>
/// var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
/// {
///     Deadline = "15m",
///     OnDeadline = () => openai.Chat.Completions.Create(...),
/// });
/// job.Submit(() => openai.Batches.Create(...));
/// var result = await job.ResultAsync();
/// </code>
/// </example>
/// <para>
/// If the batch finishes before the deadline you get its result. If the deadline
/// arrives first we cancel the batch (best-effort), run <c>OnDeadline</c> and
/// return that instead - so the caller's job always gets an answer, on time.
/// Every fallback is reported down the existing #101 accuracy path
/// (<c>acted_verdict=false</c> on a completion) so the server can score the
/// prediction; nothing new is sent.
/// </para>
/// </remarks>
public sealed class BatchJob
{
    // -------------------------------------------------------- poll cadence
    //
    // The floor is the rate-limit guard: never poll faster than this, no matter
    // how eager the schedule, because a one-second loop against a 24-hour job is
    // 86,400 requests and an angry provider. The ceiling stops the backoff
    // running away - once the interval reaches it we keep polling at that cadence
    // rather than doubling forever. The base is where the schedule starts when we
    // have no p50 to inform it. All three are seconds; every one is overridable.
    internal const double PollFloorS = 5.0;      // rate-limit floor: never faster
    internal const double PollBaseS = 5.0;       // first interval with no p50
    internal const double PollCeilingS = 300.0;  // backoff ceiling: never slower
    internal const double PollBackoff = 2.0;     // multiply the interval each miss
    internal const double PollJitter = 0.5;      // full-jitter fraction (0..1)

    // How much of a model's measured p50 we spend before the first poll. A median
    // queue time of forty minutes means the batch is very unlikely to be done in
    // the first few minutes, so polling then only burns rate limit.
    internal const double PollP50Fraction = 0.5;

    private readonly BatchwatchClient _bw;
    private readonly BatchJobOptions _options;

    private readonly Func<object, bool> _poll;
    private readonly Action<object> _cancel;
    private readonly Func<object, object> _resultOf;
    private readonly Func<object, bool> _succeeded;
    private readonly Func<object, bool> _expired;

    private readonly double? _deadlineS;
    private readonly double _pollFloor;
    private readonly double _pollCeiling;
    private readonly double _pollBase;
    private readonly double _pollBackoff;
    private readonly double _pollJitter;
    private readonly bool _useP50Cadence;

    // Injectable seams for deterministic tests; real time/random otherwise. The
    // clock returns monotonic seconds; sleep is a delay of the given seconds.
    private readonly Func<double> _clock;
    private readonly Func<double, Task> _sleep;
    private readonly Func<double> _rand;

    // Shared state guarded by _gate. The blocking wait, the non-blocking driver
    // and the caller reading properties can all touch these, so one lock owns
    // them all (Hard rule 4).
    private readonly object _gate = new();
    private object? _handle;                 // the provider's batch object
    private double _submittedAt;             // monotonic clock at submit
    private object? _result;
    private bool _fellBack;                  // did the deadline guard fire?
    private bool _expiredFlag;               // did the batch hit the 24h expiry?
    private bool _resolved;                  // has ResultAsync run to completion?
    private double? _interval;               // current backoff interval, lazily seeded
    private int _pollCount;                  // how many times we asked "are you done?"

    // Per-job retry registry (#180). Assigned lazily so a job that never retries
    // carries no dict; keyed on the sorted set of failed ids. The value is a
    // Lazy<BatchJob> so the build+resubmit for a given failure set runs AT MOST
    // ONCE even under concurrent RetryFailed callers (exactly-one-resubmit), and
    // every caller converges on the same child.
    private Dictionary<string, Lazy<BatchJob>>? _retries;

    internal BatchJob(BatchwatchClient bw, string model, BatchJobOptions? options)
    {
        _bw = bw;
        _options = options ?? new BatchJobOptions();
        Model = model;

        _poll = _options.Poll ?? DefaultPoll;
        _cancel = _options.Cancel ?? DefaultCancel;
        _resultOf = _options.ResultOf ?? DefaultResult;
        _succeeded = _options.Succeeded ?? DefaultSucceeded;
        _expired = _options.Expired ?? DefaultExpired;

        // Duration parse reuses the client's ONE seconds parser (#178/#179: one
        // duration language, not two). An unparseable string is no guard.
        _deadlineS = BatchwatchClient.Seconds(_options.Deadline);

        // Poll cadence (#179). The floor and ceiling are the two guard rails; the
        // base is stored raw because EVERY interval that reaches a sleep goes
        // through Clamp(), which is the ONE place the floor and ceiling are
        // applied (P7: one canonical clamp, so the rate-limit floor cannot be
        // half-removed). A base below the floor therefore still polls at the
        // floor, without a second clamp here to keep in step with the first.
        var pollBase = _options.PollBase ?? PollBaseS;
        var pollFloor = _options.PollFloor ?? PollFloorS;
        _pollFloor = Math.Max(0.001, pollFloor);
        _pollCeiling = Math.Max(_pollFloor, _options.PollCeiling ?? PollCeilingS);
        _pollBase = Math.Max(0.0, pollBase);
        _pollBackoff = Math.Max(1.0, _options.PollBackoff ?? PollBackoff);
        _pollJitter = Math.Min(1.0, Math.Max(0.0, _options.PollJitter ?? PollJitter));
        _useP50Cadence = _options.UseP50Cadence;

        _clock = _options.Clock ?? DefaultClock;
        _sleep = _options.Sleep ?? DefaultSleep;
        _rand = _options.Rng ?? SharedRandom;
    }

    /// <summary>The model name, as everywhere else in the client.</summary>
    public string Model { get; }

    /// <summary>The provider, for the outcome measurement's provider field.</summary>
    public string Provider => _options.Provider;

    // ------------------------------------------------------------- lifecycle

    /// <summary>
    /// Run the caller's batch-create callable and remember the handle.
    /// </summary>
    /// <remarks>
    /// <paramref name="create"/> is a zero-argument callable that returns the
    /// provider's batch object - typically <c>() =&gt; openai.Batches.Create(...)</c>.
    /// We call it, store what it returns, and start the deadline clock. We never
    /// inspect the payload it built; the handle is opaque to us except for the
    /// questions the poll/result callables ask of it. Raising from
    /// <paramref name="create"/> is the caller's own error and is left untouched.
    /// </remarks>
    /// <exception cref="BatchJobError">If this job was already submitted.</exception>
    public object Submit(Func<object> create)
    {
        if (create is null)
        {
            throw new ArgumentNullException(nameof(create));
        }
        lock (_gate)
        {
            if (_handle is not null)
            {
                throw new BatchJobError(
                    "batchwatch: this job was already submitted - create a new "
                    + "bw.Batch(...) for a second batch");
            }
        }
        var handle = create();
        lock (_gate)
        {
            _handle = handle;
            _submittedAt = _clock();
        }
        return handle;
    }

    /// <summary>
    /// Block until the batch finishes, or the deadline fires.
    /// </summary>
    /// <remarks>
    /// Returns the batch result if it completed in time, otherwise the result of
    /// <c>OnDeadline</c>. Idempotent: a second call returns the same result
    /// without re-waiting or re-reporting.
    /// </remarks>
    /// <exception cref="BatchJobError">If called before <see cref="Submit"/>.</exception>
    public async Task<object?> ResultAsync()
    {
        lock (_gate)
        {
            if (_resolved)
            {
                return _result;
            }
            if (_handle is null)
            {
                throw new BatchJobError(
                    "batchwatch: ResultAsync() before Submit() - call "
                    + "job.Submit(() => openai.Batches.Create(...)) first");
            }
        }

        var completedInTime = await WaitAsync().ConfigureAwait(false);
        var handle = Handle();
        object? result;
        if (completedInTime && _succeeded(handle))
        {
            result = _resultOf(handle);
            ReportOutcome(fellBack: false);
        }
        else
        {
            result = await FallbackAsync(timedOut: !completedInTime).ConfigureAwait(false);
        }
        lock (_gate)
        {
            _result = result;
            _resolved = true;
        }
        return result;
    }

    // ------------------------------------------------------------- the poll loop
    //
    // #179 owns the wait. The contract ResultAsync leans on:
    //
    //   WaitAsync() -> true  if the batch reached a terminal status before the
    //                        deadline (ResultAsync then asks Succeeded/Expired
    //                        what to do with it)
    //                  false if the deadline arrived first
    //   side:  it must NOT cancel, report, or fall back. Deciding what a false
    //          means is ResultAsync's job, so the waiting strategy stays
    //          independent of the deadline-guard policy.

    private async Task<bool> WaitAsync()
    {
        // Seed OUTSIDE the lock: SeedInterval may do a (fail-open) network read for
        // the p50, and we must not hold _gate across it.
        var seed = SeedInterval();
        lock (_gate)
        {
            _interval = seed;
        }
        while (true)
        {
            var state = ClassifyPoll();
            if (state != PollState.Running)
            {
                return true;
            }
            if (PastDeadline())
            {
                return false;
            }
            await _sleep(SleepFor()).ConfigureAwait(false);
            lock (_gate)
            {
                _interval = AdvanceInterval(_interval!.Value);
            }
        }
    }

    /// <summary>
    /// Take one non-blocking step of the poll loop and report the state.
    /// </summary>
    /// <remarks>
    /// The non-blocking variant (card #179): an async or worker context can drive
    /// the wait itself instead of handing us a thread. Call it, read the returned
    /// <see cref="PollState"/>, and - if it is <c>Running</c> - sleep
    /// <see cref="NextInterval"/> (which we have already advanced) before the next
    /// call. <see cref="ResultAsync"/> is still the way to get the value once a
    /// step returns a terminal state; this only reports where the batch is. Unlike
    /// <see cref="ResultAsync"/> this never sleeps and never falls back.
    /// </remarks>
    /// <exception cref="BatchJobError">If called before <see cref="Submit"/>.</exception>
    public PollState PollOnce()
    {
        bool needSeed;
        lock (_gate)
        {
            if (_handle is null)
            {
                throw new BatchJobError(
                    "batchwatch: PollOnce() before Submit() - call "
                    + "job.Submit(() => openai.Batches.Create(...)) first");
            }
            needSeed = _interval is null;
        }
        if (needSeed)
        {
            // Seed OUTSIDE the lock (SeedInterval may do a fail-open network read).
            var seed = SeedInterval();
            lock (_gate)
            {
                _interval ??= seed;
            }
        }
        var state = ClassifyPoll();
        if (state == PollState.Running)
        {
            lock (_gate)
            {
                _interval = AdvanceInterval(_interval!.Value);
            }
        }
        return state;
    }

    /// <summary>
    /// Seconds to sleep before the next <see cref="PollOnce"/>, jitter applied.
    /// Already includes the rate-limit floor and the jitter, so an async driver
    /// can sleep exactly this and match the blocking loop's cadence.
    /// </summary>
    public double NextInterval
    {
        get
        {
            bool needSeed;
            lock (_gate)
            {
                needSeed = _interval is null;
            }
            if (needSeed)
            {
                // Seed OUTSIDE the lock (SeedInterval may do a fail-open network read).
                var seed = SeedInterval();
                lock (_gate)
                {
                    _interval ??= seed;
                }
            }
            return SleepFor();
        }
    }

    /// <summary>
    /// How many times we have asked the batch whether it is done. This is the
    /// number that gets someone rate-limited (card #179 DoD 2).
    /// </summary>
    public int PollCount
    {
        get { lock (_gate) { return _pollCount; } }
    }

    /// <summary>
    /// True once the batch was seen to reach the 24h expiry - a distinct terminal
    /// state, never folded into a timeout (card #179 DoD 4).
    /// </summary>
    public bool Expired
    {
        get { lock (_gate) { return _expiredFlag; } }
    }

    /// <summary>True once the deadline guard has fired and the fallback was used.</summary>
    public bool FellBack
    {
        get { lock (_gate) { return _fellBack; } }
    }

    private PollState ClassifyPoll()
    {
        var handle = Handle();
        lock (_gate)
        {
            _pollCount++;
        }
        if (!_poll(handle))
        {
            return PollState.Running;
        }
        // Terminal. Which kind?
        if (_expired(handle))
        {
            lock (_gate) { _expiredFlag = true; }
            return PollState.Expired;
        }
        if (_succeeded(handle))
        {
            return PollState.Done;
        }
        return PollState.Failed;
    }

    // ---------------------------------------------------- cadence + backoff

    private double SeedInterval()
    {
        var baseInterval = _pollBase;
        if (_useP50Cadence)
        {
            var p50 = MeasuredP50();
            if (p50 is > 0)
            {
                baseInterval = p50.Value * PollP50Fraction;
            }
        }
        return Clamp(baseInterval);
    }

    private double AdvanceInterval(double interval) => Clamp(interval * _pollBackoff);

    /// <summary>
    /// The ONE place the rate-limit floor and the ceiling are applied (P7). Every
    /// interval that reaches a sleep passes through here, so the floor cannot be
    /// half-removed.
    /// </summary>
    private double Clamp(double interval)
        => Math.Max(_pollFloor, Math.Min(_pollCeiling, interval));

    /// <summary>
    /// The model's measured p50 queue time in seconds, or null. Reuses the
    /// client's existing read of /v1/wait (WaitNowAsync) - no new route, no new
    /// payload field. Fails open by construction: WaitNowAsync already swallows
    /// every error and returns null when it cannot answer, and we defend once more
    /// here so a malformed number can never take the poll loop down. A null means
    /// "poll on the fixed schedule", never "stop polling".
    /// </summary>
    private double? MeasuredP50()
    {
        try
        {
            using var info = _bw.WaitNowAsync(Model, Provider, "batch")
                .GetAwaiter().GetResult();
            if (info is null)
            {
                return null;
            }
            foreach (var key in new[] { "p50_s", "observed_wait_s", "planning_wait_s" })
            {
                if (info.RootElement.TryGetProperty(key, out var v)
                    && v.ValueKind == JsonValueKind.Number
                    && v.TryGetDouble(out var d))
                {
                    return d;
                }
            }
            return null;
        }
        catch (Exception e)
        {
            _bw.OnError(e);
            return null;
        }
    }

    private bool PastDeadline()
    {
        if (_deadlineS is null)
        {
            return false;
        }
        lock (_gate)
        {
            return (_clock() - _submittedAt) >= _deadlineS.Value;
        }
    }

    /// <summary>
    /// Sleep before the next poll: jittered interval, clamped to the deadline.
    /// Full jitter: the actual sleep is drawn uniformly from
    /// [max(floor, (1-jitter)*interval), interval]. interval is already floored
    /// (it comes from Clamp), and we floor the window bottom too, so jitter can
    /// spread a fleet that all submitted at once without any client ever dipping
    /// under the rate-limit floor. Then we clamp to the deadline so a coarse
    /// interval never overshoots the guard.
    /// </summary>
    private double SleepFor()
    {
        double interval;
        double submittedAt;
        lock (_gate)
        {
            interval = _interval ?? Clamp(_pollBase);
            submittedAt = _submittedAt;
        }
        var low = Math.Max(_pollFloor, interval * (1.0 - _pollJitter));
        var delay = low + (interval - low) * _rand();
        if (_deadlineS is null)
        {
            return delay;
        }
        var remaining = _deadlineS.Value - (_clock() - submittedAt);
        return Math.Max(0.0, Math.Min(delay, remaining));
    }

    // ------------------------------------------------------------- fallback

    private async Task<object?> FallbackAsync(bool timedOut)
    {
        bool expiredFlag;
        lock (_gate)
        {
            _fellBack = true;
            expiredFlag = _expiredFlag;
        }
        // Best-effort cancel first, so we are not paying for a batch nobody will
        // read. A cancel failure is swallowed - the fallback matters more.
        try
        {
            _cancel(Handle());
        }
        catch (Exception e)
        {
            _bw.OnError(e);
        }

        if (_options.OnDeadline is null && _options.OnDeadlineAsync is null)
        {
            throw new BatchJobError(
                "batchwatch: the batch " + WhyFallback(timedOut, expiredFlag)
                + " but no OnDeadline fallback was given - pass OnDeadline = "
                + "() => openai.Chat.Completions.Create(...) to bw.Batch(...)");
        }

        // Report BEFORE running the fallback: the outcome is already known (the
        // batch would have missed), and the report goes out on a background task,
        // so it costs the caller's own call nothing. Reporting after would tie our
        // measurement to how long the caller's fallback takes.
        ReportOutcome(fellBack: true);

        if (_options.OnDeadlineAsync is not null)
        {
            return await _options.OnDeadlineAsync().ConfigureAwait(false);
        }
        return _options.OnDeadline!();
    }

    /// <summary>
    /// Record the prediction outcome down the existing #101 accuracy path. A
    /// deadline fallback IS the server's run_sync case; a batch that completed in
    /// time is the run_batch hit. Reuses the client's Track/outcome machinery (no
    /// new route). Failing to report must never affect the caller's job, so this
    /// rides the same background + fail-open contract as Track.
    /// </summary>
    private void ReportOutcome(bool fellBack)
    {
        try
        {
            _bw.RecordJobOutcome(Model, Provider, actedVerdict: !fellBack,
                                 deadlineS: _deadlineS);
        }
        catch (Exception e)
        {
            _bw.OnError(e);
        }
    }

    // ------------------------------------------------- partial completion (#180)

    /// <summary>
    /// Split the batch into landed / failed / expired, mapped by custom_id.
    /// </summary>
    /// <remarks>
    /// A real batch is not binary: a job of 20,000 requests can come back with
    /// some landed, some failed per-request, and some never returned before the
    /// 24h expiry. <see cref="BatchResult"/> separates them, with counts and the
    /// per-request ids, so the caller can act. Mapping is by <c>custom_id</c>,
    /// never by index: provider result ordering is not guaranteed. Pass neither
    /// argument and we read the whole-batch terminal status off the handle
    /// instead - the coarse view for a provider that reports no per-request lines.
    /// </remarks>
    /// <param name="results">
    /// The per-request outcomes the caller downloaded from THEIR provider (we
    /// never fetch content). Each item carries a <c>custom_id</c> and either a
    /// success or an error.
    /// </param>
    /// <param name="customIds">The full set of ids the caller SUBMITTED; any id
    /// with no result line is expired (outstanding at the 24h cutoff).</param>
    public BatchResult Split(IEnumerable? results = null, IEnumerable? customIds = null)
        => BatchResult.FromResults(this, results, customIds);

    /// <summary>
    /// Resubmit ONLY the failed subset, once, with an idempotency key.
    /// </summary>
    /// <remarks>
    /// <paramref name="resubmit"/> is a callable the caller hands us -
    /// <c>resubmit(failedIds)</c> - that recreates a batch over just those ids.
    /// Same epic rule: we take the callable, never the payload. Idempotent by
    /// construction: calling it twice submits ONE retry. The key is the sorted set
    /// of failed ids - a pure function of WHAT is being retried, not of when.
    /// Returns the child <see cref="BatchJob"/>, or null when there is nothing to
    /// retry (an empty failure set is a no-op, not an empty batch).
    /// </remarks>
    public BatchJob? RetryFailed(Func<List<string>, object> resubmit, BatchResult? result = null)
    {
        if (resubmit is null)
        {
            throw new ArgumentNullException(nameof(resubmit));
        }
        var res = result ?? Split();
        var failedIds = res.FailedIds.OrderBy(x => x, StringComparer.Ordinal).ToList();
        if (failedIds.Count == 0)
        {
            return null;
        }
        var key = string.Join(" ", failedIds);
        // Exactly one resubmit under concurrency. A plain "check, build+submit
        // outside the lock, re-check, store" (Go's double-check) guarantees one
        // REGISTERED child but NOT one resubmit: every racer that clears the first
        // check runs resubmit before the loser is discarded, so a busy caller can
        // double-submit a 20,000-request job - the exact expensive failure #180
        // forbids. So we reserve the key under the lock with a Lazy whose factory
        // does the build+submit: LazyThreadSafetyMode.ExecutionAndPublication runs
        // that factory AT MOST ONCE across all threads and publishes the same
        // instance to every caller. The lock only guards the dictionary insert (a
        // fast operation); the potentially slow resubmit runs inside the Lazy,
        // outside the lock, but still exactly once.
        Lazy<BatchJob> lazyChild;
        lock (_gate)
        {
            _retries ??= new Dictionary<string, Lazy<BatchJob>>(StringComparer.Ordinal);
            if (!_retries.TryGetValue(key, out lazyChild!))
            {
                lazyChild = new Lazy<BatchJob>(() =>
                {
                    var child = _bw.Batch(Model, new BatchJobOptions
                    {
                        Deadline = null,
                        OnDeadline = _options.OnDeadline,
                        OnDeadlineAsync = _options.OnDeadlineAsync,
                        Provider = Provider,
                    });
                    child.Submit(() => resubmit(new List<string>(failedIds)));
                    return child;
                }, LazyThreadSafetyMode.ExecutionAndPublication);
                _retries[key] = lazyChild;
            }
        }
        // .Value forces the factory (build + single resubmit) on first realisation,
        // or returns the already-built child on a repeat - the SAME cached child
        // every SDK returns, never a second submit.
        return lazyChild.Value;
    }

    // ------------------------------------------------------ internal helpers

    /// <summary>The handle, once submitted. Throws if it was never set.</summary>
    internal object Handle()
    {
        lock (_gate)
        {
            if (_handle is null)
            {
                throw new BatchJobError(
                    "batchwatch: the job has no handle - Submit() first");
            }
            return _handle;
        }
    }

    private static double DefaultClock()
        => System.Diagnostics.Stopwatch.GetTimestamp()
           / (double)System.Diagnostics.Stopwatch.Frequency;

    private static Task DefaultSleep(double seconds)
        => Task.Delay(TimeSpan.FromSeconds(Math.Max(0.0, seconds)));

    private static readonly Random _random = new();

    private static double SharedRandom()
    {
        lock (_random)
        {
            return _random.NextDouble();
        }
    }

    // ------------------------------------------------------ duck-typed defaults
    //
    // The common OpenAI / Anthropic batch object exposes a `status` string. We
    // read it and nothing else - we never touch the payload. A provider whose
    // handle does not look like this passes its own callable on BatchJobOptions.

    /// <summary>
    /// Terminal batch statuses across the providers we have seen. Mirrors the
    /// status maps used elsewhere (completed / failed / expired / cancelled), plus
    /// OpenAI's "finalizing"-then-"completed" and Anthropic's "ended".
    /// </summary>
    internal static readonly HashSet<string> TerminalStatuses = new(StringComparer.Ordinal)
    {
        "completed", "complete", "succeeded", "success",
        "failed", "error", "errored",
        "expired", "cancelled", "canceled", "ended",
    };

    internal static readonly HashSet<string> ExpiredStatuses = new(StringComparer.Ordinal)
    {
        "expired",
    };

    internal static readonly HashSet<string> SuccessStatuses = new(StringComparer.Ordinal)
    {
        "completed", "complete", "succeeded", "success", "ended",
    };

    internal static bool DefaultPoll(object handle) => TerminalStatuses.Contains(StatusOf(handle));

    internal static bool DefaultSucceeded(object handle) => SuccessStatuses.Contains(StatusOf(handle));

    internal static bool DefaultExpired(object handle) => ExpiredStatuses.Contains(StatusOf(handle));

    internal static object DefaultResult(object handle) => handle;

    /// <summary>
    /// Best-effort cancel of a running batch. Duck-typed against a
    /// <c>handle.Cancel()</c> method if the provider object carries one; otherwise
    /// a no-op. Pass <c>Cancel=</c> for a provider whose cancel lives elsewhere.
    /// </summary>
    internal static void DefaultCancel(object handle)
    {
        if (handle is null)
        {
            return;
        }
        var method = handle.GetType().GetMethod(
            "Cancel", BindingFlags.Public | BindingFlags.Instance,
            binder: null, types: Type.EmptyTypes, modifiers: null);
        method?.Invoke(handle, null);
    }

    /// <summary>
    /// The lower-cased status string of a handle, or <c>""</c>. Duck-typed: reads
    /// a <c>status</c>/<c>Status</c> off a <see cref="JsonElement"/>, an
    /// <see cref="IDictionary"/>, or a plain object (property/field via
    /// reflection), and nothing else. Never touches the payload.
    /// </summary>
    internal static string StatusOf(object? handle)
    {
        var status = ReadMember(handle, "status") ?? ReadMember(handle, "Status");
        return status is null ? string.Empty : status.ToLowerInvariant();
    }

    /// <summary>
    /// Read one named field off a duck-typed handle as a string, or null. Handles
    /// <see cref="JsonElement"/>, <see cref="IDictionary"/> (string keys) and a
    /// plain object with a matching property or field. Only the named envelope
    /// field is read - never the request or response body.
    /// </summary>
    internal static string? ReadMember(object? handle, string name)
    {
        switch (handle)
        {
            case null:
                return null;
            case JsonElement je:
                if (je.ValueKind == JsonValueKind.Object
                    && je.TryGetProperty(name, out var prop))
                {
                    return JsonMemberToString(prop);
                }
                return null;
            case IDictionary<string, object?> sd:
                return sd.TryGetValue(name, out var dv) && dv is not null
                    ? dv.ToString()
                    : null;
            case IDictionary dict:
                if (dict.Contains(name))
                {
                    var v = dict[name];
                    return v?.ToString();
                }
                return null;
        }

        var type = handle.GetType();
        var property = type.GetProperty(name, BindingFlags.Public | BindingFlags.Instance);
        if (property is not null && property.GetIndexParameters().Length == 0)
        {
            return property.GetValue(handle)?.ToString();
        }
        var field = type.GetField(name, BindingFlags.Public | BindingFlags.Instance);
        if (field is not null)
        {
            return field.GetValue(handle)?.ToString();
        }
        return null;
    }

    private static string? JsonMemberToString(JsonElement e)
        => e.ValueKind switch
        {
            JsonValueKind.String => e.GetString(),
            JsonValueKind.Null => null,
            JsonValueKind.Number => e.GetRawText(),
            _ => e.GetRawText(),
        };

    private static string WhyFallback(bool timedOut, bool expired)
    {
        if (timedOut)
        {
            return "missed its deadline";
        }
        if (expired)
        {
            return "expired (24h)";
        }
        return "did not succeed";
    }
}

/// <summary>
/// The outcome of a single non-blocking poll - the async/worker driver's view.
/// </summary>
/// <remarks>
/// <see cref="BatchJob.PollOnce"/> returns one of these so a caller driving
/// the loop from their own event loop can decide what to do next without reading
/// provider internals. <c>Expired</c> and <c>Failed</c> both fall back the same
/// way inside <see cref="BatchJob.ResultAsync"/>; they are kept separate here
/// because the caller - and #180's measurement - must be able to tell them apart.
/// </remarks>
public enum PollState
{
    /// <summary>Not terminal yet; sleep <see cref="BatchJob.NextInterval"/> and poll again.</summary>
    Running,

    /// <summary>Terminal and successful; call <see cref="BatchJob.ResultAsync"/> for the value.</summary>
    Done,

    /// <summary>Terminal via the 24h expiry; a DISTINCT state, never a silent timeout.</summary>
    Expired,

    /// <summary>Terminal but not successful (failed / cancelled).</summary>
    Failed,
}

/// <summary>
/// Raised for a misuse of the job API that we must not paper over.
/// </summary>
/// <remarks>
/// The measurement path fails open, because a lost telemetry call must never
/// stand in the way of the user's job. The job path is different: it IS the
/// user's job. If we cannot run it as asked - no submit before a result, no
/// fallback to fall back to, a double submit - a silent no-op would strand the
/// caller waiting on a result that never comes. So we say it out loud instead.
/// </remarks>
public sealed class BatchJobError : Exception
{
    /// <summary>Create the error with a message describing the misuse.</summary>
    public BatchJobError(string message) : base(message) { }
}

/// <summary>
/// Options for <see cref="BatchwatchClient.Batch"/>: the deadline guard, the
/// fallback, the poll cadence and the duck-type overrides.
/// </summary>
public sealed class BatchJobOptions
{
    /// <summary>
    /// How long to wait before falling back - "15m", "6h", a bare number of
    /// seconds, or null for no guard. Same duration language as
    /// <see cref="AdviceOptions.MaxWait"/>.
    /// </summary>
    public string? Deadline { get; set; }

    /// <summary>
    /// A zero-argument callable run when the deadline fires, whose result becomes
    /// the job's result. Required only if a deadline can actually fire. Use
    /// <see cref="OnDeadlineAsync"/> for an async fallback.
    /// </summary>
    public Func<object>? OnDeadline { get; set; }

    /// <summary>An async fallback, run when the deadline fires. Preferred over
    /// <see cref="OnDeadline"/> when the fallback is itself async.</summary>
    public Func<Task<object>>? OnDeadlineAsync { get; set; }

    /// <summary>For the outcome measurement's provider field.</summary>
    public string Provider { get; set; } = "openai";

    /// <summary>The first interval when no p50 is known, in seconds.</summary>
    public double? PollBase { get; set; }

    /// <summary>The rate-limit floor, in seconds: never poll faster than this.</summary>
    public double? PollFloor { get; set; }

    /// <summary>The backoff ceiling, in seconds: never poll slower than this.</summary>
    public double? PollCeiling { get; set; }

    /// <summary>The multiplier applied to the interval each miss.</summary>
    public double? PollBackoff { get; set; }

    /// <summary>Full-jitter fraction (0..1): the sleep is drawn from
    /// [(1-j)*interval, interval].</summary>
    public double? PollJitter { get; set; }

    /// <summary>False to ignore the measured p50 and always start at
    /// <see cref="PollBase"/>.</summary>
    public bool UseP50Cadence { get; set; } = true;

    /// <summary>Override: is this handle finished? Duck-types against a status
    /// string by default.</summary>
    public Func<object, bool>? Poll { get; set; }

    /// <summary>Override: best-effort cancel of a running batch.</summary>
    public Action<object>? Cancel { get; set; }

    /// <summary>Override: what the caller gets back for a completed batch (the
    /// handle itself by default).</summary>
    public Func<object, object>? ResultOf { get; set; }

    /// <summary>Override: did the batch finish successfully?</summary>
    public Func<object, bool>? Succeeded { get; set; }

    /// <summary>Override: did the batch reach the 24h expiry?</summary>
    public Func<object, bool>? Expired { get; set; }

    /// <summary>Injectable clock seam for deterministic tests; returns monotonic
    /// seconds. Leave null for real time.</summary>
    public Func<double>? Clock { get; set; }

    /// <summary>Injectable sleep seam for deterministic tests; delays the given
    /// number of seconds. Leave null for a real <see cref="Task.Delay(TimeSpan)"/>.</summary>
    public Func<double, Task>? Sleep { get; set; }

    /// <summary>Injectable rng seam for deterministic tests; returns a value in
    /// [0,1). Leave null for real random.</summary>
    public Func<double>? Rng { get; set; }
}

/// <summary>
/// The split of a batch into landed / failed / expired (#180).
/// </summary>
/// <remarks>
/// A real batch is three sets, not one: requests that landed, requests that
/// failed per-request, and requests still outstanding when the 24h expiry hit.
/// Reporting only "completed" loses the last two, which is exactly where silent
/// data loss lives. This object carries the three sets, their counts, and the
/// per-request ids, and - because provider ordering is not guaranteed - is built
/// by mapping on <c>custom_id</c>, never by index.
/// </remarks>
public sealed class BatchResult
{
    // Markers for the coarse whole-batch split and an unmappable result line. Kept
    // distinct from any real caller custom_id.
    private const string Whole = "__batchwatch_whole_batch__";
    private const string Unmapped = "__batchwatch_unmapped__";

    private readonly Dictionary<string, object?> _resultsById;

    internal BatchResult(BatchJob job, IEnumerable<string> landedIds,
                         IEnumerable<string> failedIds, IEnumerable<string> expiredIds,
                         IDictionary<string, object?>? resultsById = null)
    {
        Job = job;
        LandedIds = new List<string>(landedIds);
        FailedIds = new List<string>(failedIds);
        ExpiredIds = new List<string>(expiredIds);
        _resultsById = resultsById is null
            ? new Dictionary<string, object?>(StringComparer.Ordinal)
            : new Dictionary<string, object?>(resultsById, StringComparer.Ordinal);
    }

    /// <summary>The job this split came from.</summary>
    public BatchJob Job { get; }

    /// <summary>The ids that landed cleanly.</summary>
    public IReadOnlyList<string> LandedIds { get; }

    /// <summary>The ids that failed per-request.</summary>
    public IReadOnlyList<string> FailedIds { get; }

    /// <summary>The ids still outstanding at the 24h expiry.</summary>
    public IReadOnlyList<string> ExpiredIds { get; }

    /// <summary>Count that came back clean.</summary>
    public int Landed => LandedIds.Count;

    /// <summary>Count that failed per-request.</summary>
    public int Failed => FailedIds.Count;

    /// <summary>Count still outstanding at the 24h cutoff.</summary>
    public int Expired => ExpiredIds.Count;

    /// <summary>Every submitted request, across the three sets.</summary>
    public int Total => Landed + Failed + Expired;

    /// <summary>
    /// True only when every submitted request landed. No silent success: a job
    /// with anything failed or outstanding at expiry is NOT complete (card #180
    /// DoD 5).
    /// </summary>
    public bool Complete => Total > 0 && Failed == 0 && Expired == 0;

    /// <summary>
    /// The caller's own landed result for one <paramref name="customId"/>, or
    /// null. A lookup by id, so out-of-order provider results still reach the
    /// right caller object.
    /// </summary>
    public object? ResultFor(string customId)
        => _resultsById.TryGetValue(customId, out var v) ? v : null;

    internal static BatchResult FromResults(BatchJob job, IEnumerable? results,
                                            IEnumerable? customIds)
    {
        if (results is null && customIds is null)
        {
            return FromHandle(job);
        }

        var landed = new List<string>();
        var failed = new List<string>();
        var seen = new Dictionary<string, object?>(StringComparer.Ordinal);
        var resultsById = new Dictionary<string, object?>(StringComparer.Ordinal);

        if (results is not null)
        {
            foreach (var item in results)
            {
                var cid = CustomIdOf(item);
                if (cid is null)
                {
                    // A line we cannot map is not silently dropped into "landed" -
                    // that would be the zip-by-index mistake in another guise. It
                    // counts as failed so the caller sees the reconciliation gap.
                    failed.Add(Unmapped);
                    continue;
                }
                seen[cid] = item;
                if (IsError(item))
                {
                    failed.Add(cid);
                }
                else
                {
                    landed.Add(cid);
                    resultsById[cid] = item;
                }
            }
        }

        // Anything submitted but never returned is outstanding at expiry.
        var submitted = new List<string>();
        if (customIds is not null)
        {
            foreach (var id in customIds)
            {
                if (id is not null)
                {
                    submitted.Add(id.ToString()!);
                }
            }
        }
        else
        {
            submitted.AddRange(seen.Keys);
        }
        var expired = submitted.Where(id => !seen.ContainsKey(id)).ToList();

        return new BatchResult(job, landed, failed, expired, resultsById);
    }

    /// <summary>
    /// Coarse split from the whole-batch terminal status, for a provider that
    /// gives us no per-request lines: an expired handle is all-expired, a
    /// non-success terminal handle all-failed, a success all-landed.
    /// </summary>
    private static BatchResult FromHandle(BatchJob job)
    {
        var handle = job.Handle();
        if (BatchJob.DefaultExpired(handle) || job.Expired)
        {
            return new BatchResult(job, Array.Empty<string>(), Array.Empty<string>(),
                                   new[] { Whole });
        }
        if (BatchJob.DefaultSucceeded(handle))
        {
            return new BatchResult(job, new[] { Whole }, Array.Empty<string>(),
                                   Array.Empty<string>());
        }
        return new BatchResult(job, Array.Empty<string>(), new[] { Whole },
                               Array.Empty<string>());
    }

    /// <summary>
    /// The <c>custom_id</c> of a provider result line, or null. Duck-typed: reads
    /// <c>custom_id</c> off a <see cref="JsonElement"/>, an <see cref="IDictionary"/>,
    /// or a plain object - the field OpenAI and Anthropic both round-trip on a
    /// batch line. Nothing else is read; we never touch the request or response.
    /// </summary>
    internal static string? CustomIdOf(object? item)
        => BatchJob.ReadMember(item, "custom_id") ?? BatchJob.ReadMember(item, "customId")
           ?? BatchJob.ReadMember(item, "CustomId");

    /// <summary>
    /// Did this per-request line fail? Duck-typed against the provider shape: an
    /// <c>error</c> (non-null) on failure, or a <c>response</c> with a non-2xx
    /// <c>status_code</c>. We read only those envelope fields - never the body.
    /// </summary>
    internal static bool IsError(object? item)
    {
        if (HasNonNullError(item))
        {
            return true;
        }
        var code = StatusCodeOf(item);
        if (code is not null)
        {
            return !(code.Value >= 200 && code.Value < 300);
        }
        return false;
    }

    private static bool HasNonNullError(object? item)
    {
        switch (item)
        {
            case null:
                return false;
            case JsonElement je:
                return je.ValueKind == JsonValueKind.Object
                       && je.TryGetProperty("error", out var e)
                       && e.ValueKind != JsonValueKind.Null;
            case IDictionary<string, object?> sd:
                return sd.TryGetValue("error", out var sv) && sv is not null;
            case IDictionary dict:
                return dict.Contains("error") && dict["error"] is not null;
        }
        var prop = item.GetType().GetProperty("error",
            BindingFlags.Public | BindingFlags.Instance);
        if (prop is not null && prop.GetIndexParameters().Length == 0)
        {
            return prop.GetValue(item) is not null;
        }
        return false;
    }

    private static int? StatusCodeOf(object? item)
    {
        object? response = item switch
        {
            null => null,
            JsonElement je => je.ValueKind == JsonValueKind.Object
                              && je.TryGetProperty("response", out var r)
                              && r.ValueKind == JsonValueKind.Object
                ? r
                : (object?)null,
            IDictionary<string, object?> sd => sd.TryGetValue("response", out var sv) ? sv : null,
            IDictionary dict => dict.Contains("response") ? dict["response"] : null,
            _ => item.GetType().GetProperty("response",
                     BindingFlags.Public | BindingFlags.Instance)?.GetValue(item),
        };
        if (response is null)
        {
            return null;
        }
        var raw = BatchJob.ReadMember(response, "status_code");
        if (raw is not null
            && int.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var code))
        {
            return code;
        }
        return null;
    }
}
