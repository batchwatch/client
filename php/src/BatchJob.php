<?php

declare(strict_types=1);

// The high-level batch job - the client does the annoying parts.
//
// The epic's core promise is *"we take the callable, never the payload"*. Every
// other batchwatch surface answers a question and hands the decision back to
// you; this one carries it out. You hand us two callables - the batch-create and
// the synchronous fallback - and we run them, watch the deadline, poll the
// batch, and give you a result. We never see or construct the provider payload:
// there is no field for it, by construction, exactly as with track().
//
//     $job = $bw->batch('gpt-5.6-sol', deadline: '15m',
//                       onDeadline: fn () => $client->chat->completions->create(...));
//     $job->submit(fn () => $client->batches->create(...));
//     $result = $job->result();
//
// What happens:
//
// * $job->submit($fn) runs your batch-create callable and remembers the handle
//   it returned and the time it started. We never look inside the handle beyond
//   the questions we have to ask it - is it done, did it succeed, what did it
//   return - and those go through callables you can override.
// * $job->result() waits for the batch. If it finishes before the deadline you
//   get its result. If the deadline arrives first, we cancel the batch
//   (best-effort), run $onDeadline and give you *that* result instead - your job
//   still gets an answer, on time.
// * Every fallback is a measured prediction outcome. A deadline miss is the
//   server's #101 run_sync case, so we report it down the SAME accuracy path
//   track() already uses: a completion carrying acted_verdict=false and the
//   deadline_s we were given. No second reporter, no new route, no payload.
//
// The wait itself (#179) owns the poll loop so the caller does not: exponential
// backoff with jitter, a rate-limit floor so a naive one-second loop against a
// 24-hour job cannot fire 86,400 requests, a ceiling so the interval does not
// run away, and a first cadence informed by our own measured p50 for the model.
// All of it fails open: if batchwatch cannot tell us the p50, we poll on the
// fixed fallback schedule rather than stopping.
//
// Partial completion (#180) is the third promise: a real batch of 20,000
// requests comes back with some landed, some failed per-request, and some never
// returned before the 24-hour expiry. BatchJob::split() hands you a BatchResult
// that separates those three, mapped back to your own objects by custom_id
// (never by index - provider ordering is not guaranteed), and
// BatchJob::retryFailed() resubmits only the failed subset with a stable
// idempotency key so a retry cannot duplicate the job.

namespace Batchwatch;

require_once __DIR__ . '/functions.php';
require_once __DIR__ . '/BatchJobError.php';

// ---------------------------------------------------------------- poll cadence
//
// The floor is the rate-limit guard: never poll faster than this, no matter how
// eager the schedule, because a one-second loop against a 24-hour job is 86,400
// requests and an angry provider. The ceiling stops the backoff running away -
// once the interval reaches it we keep polling at that cadence rather than
// doubling forever. The base is where the schedule starts when we have no p50 to
// inform it. All three are seconds; every one is overridable on batch(...).
const POLL_FLOOR_S = 5.0;      // rate-limit floor: never poll faster than this
const POLL_BASE_S = 5.0;      // first interval when we have no measured p50
const POLL_CEILING_S = 300.0;    // backoff ceiling: never poll slower than this
const POLL_BACKOFF = 2.0;      // multiply the interval by this each miss
const POLL_JITTER = 0.5;      // full-jitter fraction: actual sleep in [(1-j)*d, d]

// How much of a model's measured p50 we spend before the first poll. A median
// queue time of forty minutes means the batch is very unlikely to be done in the
// first few minutes, so polling then only burns rate limit. We wait a fraction
// of the p50, clamped to the ceiling, so a slow model gets a patient first poll
// and a fast one is not starved. This is the use of our own dataset that the
// card calls a genuine selling point - nobody without the measurements can do it.
const POLL_P50_FRACTION = 0.5;

// Terminal batch statuses across the providers we have seen. A job in one of
// these is not going to change again, so waiting longer is pointless. Mirrors
// the status maps in the other clients (completed / failed / expired /
// cancelled), plus OpenAI's "finalizing"-then-"completed" and Anthropic's
// "ended".
const TERMINAL_STATUSES = [
    'completed', 'complete', 'succeeded', 'success',
    'failed', 'error', 'errored',
    'expired', 'cancelled', 'canceled', 'ended',
];

// The 24h expiry is a TERMINAL state, not "keep waiting" - and it is a distinct
// one. Counting an expired job as completed pollutes the accuracy number;
// counting it as a plain failure loses the signal that the queue was slow. So we
// name it separately (both here for the poll loop and in #180's split).
const EXPIRED_STATUSES = ['expired'];

const SUCCESS_STATUSES = [
    'completed', 'complete', 'succeeded', 'success', 'ended',
];

// Markers for the coarse whole-batch split and an unmappable result line. Kept
// as sentinels rather than magic strings so they cannot collide with a real
// caller custom_id.
const WHOLE_BATCH_MARKER = "\0__batchwatch_whole_batch__";
const UNMAPPED_MARKER = "\0__batchwatch_unmapped__";

/**
 * The lower-cased status string of a handle, or "". Duck-typed.
 *
 * Reads the handle's status and nothing else - never touches the payload. We
 * accept the three shapes a provider batch object turns up in: an array key
 * ($handle['status']), an object PROPERTY ($handle->status, the OpenAI /
 * Anthropic SDK shape), or an accessor METHOD ($handle->status()). A property
 * wins over a method when both somehow exist; a method is only consulted when
 * there is no readable property, so a normal SDK object is unaffected.
 *
 * @param mixed $handle
 */
function statusOf(mixed $handle): string
{
    $status = null;
    if (is_array($handle)) {
        $status = $handle['status'] ?? null;
    } elseif (is_object($handle)) {
        if (isset($handle->status)) {
            $status = $handle->status;
        } elseif (method_exists($handle, 'status')) {
            $status = $handle->status();
        }
    }
    return $status === null ? '' : strtolower((string) $status);
}

/**
 * Is this batch finished? Duck-typed against the common provider shape.
 *
 * The OpenAI / Anthropic batch objects both expose a "status" string. We read it
 * and nothing else. "Finished" means a terminal status; anything else
 * (in_progress, validating, none) means keep waiting.
 *
 * @param mixed $handle
 */
function defaultPoll(mixed $handle): bool
{
    return in_array(statusOf($handle), TERMINAL_STATUSES, true);
}

/**
 * Did the batch finish *successfully* (as opposed to failed/expired)? Duck-typed.
 *
 * @param mixed $handle
 */
function defaultSucceeded(mixed $handle): bool
{
    return in_array(statusOf($handle), SUCCESS_STATUSES, true);
}

/**
 * Did the batch reach the 24h expiry? Duck-typed against "status".
 *
 * Kept separate from defaultSucceeded so an expiry is a distinct terminal state
 * the caller and the measurement can see - never silently a timeout.
 *
 * @param mixed $handle
 */
function defaultExpired(mixed $handle): bool
{
    return in_array(statusOf($handle), EXPIRED_STATUSES, true);
}

/**
 * What the caller gets back for a completed batch: the handle itself.
 *
 * We do not download or parse the batch output - that is the caller's data and
 * their provider SDK's job. Handing back the terminal handle lets them read
 * $handle->output_file_id (or whatever their provider calls it) themselves.
 * Override with resultOf if you want something else.
 *
 * @param mixed $handle
 * @return mixed
 */
function defaultResult(mixed $handle): mixed
{
    return $handle;
}

/**
 * Best-effort cancel of a running batch. Never throws upward.
 *
 * Duck-typed against a $handle->cancel() method if the provider object carries
 * one; otherwise a no-op. The deadline guard has already decided to fall back,
 * so a cancel that fails to land only wastes provider spend on a batch nobody
 * will read - it must never take down the caller's job. Pass a cancel override
 * for a provider whose cancel lives elsewhere.
 *
 * @param mixed $handle
 */
function defaultCancel(mixed $handle): void
{
    if (is_object($handle) && method_exists($handle, 'cancel')) {
        $handle->cancel();
    }
}

/**
 * The custom_id of a provider result line, or null. Duck-typed.
 *
 * Reads $item['custom_id'] (or the object property) - the field OpenAI and
 * Anthropic both round-trip on a batch line. Nothing else is read; we never
 * touch the request or response body.
 *
 * @param mixed $item
 */
function customIdOf(mixed $item): ?string
{
    $cid = null;
    if (is_array($item)) {
        $cid = $item['custom_id'] ?? null;
    } elseif (is_object($item)) {
        $cid = $item->custom_id ?? null;
    }
    return $cid === null ? null : (string) $cid;
}

/**
 * Did this per-request line fail? Duck-typed against the provider shape.
 *
 * A batch output line carries an "error" (non-null) on failure, or a "response"
 * with a non-2xx "status_code". We read only those envelope fields - never the
 * body - to decide failed vs landed.
 *
 * @param mixed $item
 */
function isError(mixed $item): bool
{
    $error = is_array($item) ? ($item['error'] ?? null) : (is_object($item) ? ($item->error ?? null) : null);
    if ($error) {
        return true;
    }
    $response = is_array($item) ? ($item['response'] ?? null) : (is_object($item) ? ($item->response ?? null) : null);
    if (is_array($response) && array_key_exists('status_code', $response) && $response['status_code'] !== null) {
        $code = $response['status_code'];
        if (!is_numeric($code)) {
            return false;
        }
        $code = (int) $code;
        return !($code >= 200 && $code < 300);
    }
    return false;
}

function whyFallback(bool $timedOut, bool $expired): string
{
    if ($timedOut) {
        return 'missed its deadline';
    }
    if ($expired) {
        return 'expired (24h)';
    }
    return 'did not succeed';
}

/**
 * The outcome of a single non-blocking poll - the async/worker driver's view.
 *
 * BatchJob::pollOnce() returns one of these constants so a caller driving the
 * loop from their own event loop (rather than letting result() block a thread)
 * can decide what to do next without reading provider internals:
 *
 * * RUNNING  - not terminal yet; sleep nextInterval() and poll again.
 * * DONE     - terminal and successful; call result() for the value.
 * * EXPIRED  - terminal via the 24h expiry; a DISTINCT state, never a silent
 *              timeout, so the caller can tell "the queue was slow" from "the
 *              batch failed".
 * * FAILED   - terminal but not successful (failed / cancelled).
 *
 * EXPIRED and FAILED both fall back the same way inside result(); they are kept
 * separate here because the caller - and #180's measurement - must be able to
 * tell them apart.
 */
final class PollState
{
    public const RUNNING = 'running';
    public const DONE = 'done';
    public const EXPIRED = 'expired';
    public const FAILED = 'failed';
}

/**
 * One high-level batch job: deadline guard (#178), poll loop (#179), partial
 * completion (#180).
 *
 * Created by Client::batch(). result() blocks, polling with backoff and jitter
 * until the batch is terminal or the deadline fires. For an async / worker
 * context that does not want a blocked thread, pollOnce() drives the same state
 * machine one step at a time.
 *
 * The clock / sleep / rng seams (passed in $options) exist for deterministic
 * tests: the backoff schedule and its jitter are pure functions of these, so a
 * fake clock and a fake rng pin the exact poll count with no real sleeps.
 * Production leaves them as the real time / random.
 */
final class BatchJob
{
    private Client $bw;
    private string $model;
    private string $provider;
    /** @var callable|null fn(): mixed */
    private $onDeadline;
    private ?float $deadlineS;

    /** @var callable fn(mixed $handle): bool */
    private $pollFn;
    /** @var callable fn(mixed $handle): void */
    private $cancelFn;
    /** @var callable fn(mixed $handle): mixed */
    private $resultOfFn;
    /** @var callable fn(mixed $handle): bool */
    private $succeededFn;
    /** @var callable fn(mixed $handle): bool */
    private $expiredFn;

    private float $pollFloor;
    private float $pollCeiling;
    private float $pollBase;
    private float $pollBackoff;
    private float $pollJitter;
    private bool $useP50Cadence;

    /** @var callable(): float */
    private $clock;
    /** @var callable(float): void */
    private $sleep;
    /** @var callable(): float */
    private $rng;

    /** @var mixed the provider's batch object */
    private mixed $handle = null;
    private ?float $submittedAt = null;
    /** @var mixed */
    private mixed $result = null;
    private bool $fellBackFlag = false;
    private bool $expiredFlag = false;
    private bool $resolved = false;
    private ?float $interval = null;      // current backoff interval, lazily seeded
    private int $pollCount = 0;
    /** @var array<string, BatchJob>|null keyed on the sorted failed-id set */
    private ?array $retries = null;

    /**
     * @param array<string,mixed> $options
     */
    public function __construct(
        Client $bw,
        string $model,
        int|float|string|null $deadline = null,
        ?callable $onDeadline = null,
        string $provider = 'openai',
        array $options = [],
    ) {
        $this->bw = $bw;
        $this->model = $model;
        $this->provider = $provider;
        $this->onDeadline = $onDeadline;
        $this->deadlineS = self::parseDeadline($deadline);

        // Provider-shape duck-type overrides; each falls back to the built-in.
        $this->pollFn = $options['poll'] ?? (static fn (mixed $h): bool => defaultPoll($h));
        $this->cancelFn = $options['cancel'] ?? (static fn (mixed $h) => defaultCancel($h));
        $this->resultOfFn = $options['resultOf'] ?? (static fn (mixed $h): mixed => defaultResult($h));
        $this->succeededFn = $options['succeeded'] ?? (static fn (mixed $h): bool => defaultSucceeded($h));
        $this->expiredFn = $options['expired'] ?? (static fn (mixed $h): bool => defaultExpired($h));

        // pollInterval is #178's name for the (then-fixed) poll cadence. #179
        // renamed it to pollBase (the FIRST interval before backoff) and split
        // out an explicit pollFloor (the rate-limit guard). We honour the old
        // name as an alias so #178's two-callable usage - and its tests, which
        // set a tiny interval to make the deadline fire fast - keep working
        // untouched (epic rule #4). When only pollInterval is given, a small
        // value is also taken as the floor so the deadline-guard tests still poll
        // as fast as they asked, not clamped up to the 5s default.
        $pollInterval = self::floatOrNull($options['pollInterval'] ?? null);
        $pollBase = self::floatOrNull($options['pollBase'] ?? null);
        $pollFloor = self::floatOrNull($options['pollFloor'] ?? null);
        if ($pollBase === null) {
            $pollBase = $pollInterval ?? POLL_BASE_S;
        }
        if ($pollFloor === null) {
            $pollFloor = $pollInterval !== null ? min($pollInterval, POLL_FLOOR_S) : POLL_FLOOR_S;
        }
        $pollCeiling = self::floatOrNull($options['pollCeiling'] ?? null) ?? POLL_CEILING_S;
        $pollBackoff = self::floatOrNull($options['pollBackoff'] ?? null) ?? POLL_BACKOFF;
        $pollJitter = self::floatOrNull($options['pollJitter'] ?? null) ?? POLL_JITTER;

        // Poll cadence (#179). The floor and ceiling are the two guard rails; the
        // base is stored raw because EVERY interval that reaches a sleep goes
        // through clamp(), which is the ONE place the floor and ceiling are
        // applied (P7: one canonical site, so the rate-limit floor cannot be
        // half-removed). A base below the floor therefore still polls at the
        // floor, without a second clamp here to keep in step with the first.
        $this->pollFloor = max(0.001, $pollFloor);
        $this->pollCeiling = max($this->pollFloor, $pollCeiling);
        $this->pollBase = max(0.0, $pollBase);
        $this->pollBackoff = max(1.0, $pollBackoff);
        $this->pollJitter = min(1.0, max(0.0, $pollJitter));
        $this->useP50Cadence = (bool) ($options['useP50Cadence'] ?? true);

        // Injectable seams for deterministic tests; real time/random otherwise.
        $this->clock = $options['clock'] ?? (static fn (): float => hrtime(true) / 1_000_000_000.0);
        $this->sleep = $options['sleep'] ?? (static function (float $s): void {
            if ($s > 0) {
                usleep((int) ($s * 1_000_000));
            }
        });
        $this->rng = $options['rng'] ?? (static fn (): float => mt_rand() / mt_getrandmax());
    }

    /**
     * Parse the deadline through the client's ONE duration parser (functions.php
     * seconds()), so there is one parser, not two (the epic: reuse, do not fork).
     * A bare number is seconds; an unparseable string is no guard (rule #30).
     */
    private static function parseDeadline(int|float|string|null $deadline): ?float
    {
        if ($deadline === null) {
            return null;
        }
        if (is_int($deadline) || is_float($deadline)) {
            return (float) $deadline;
        }
        return seconds($deadline);
    }

    /**
     * @param mixed $v
     */
    private static function floatOrNull(mixed $v): ?float
    {
        return ($v === null) ? null : (float) $v;
    }

    // --------------------------------------------------------------- lifecycle

    /**
     * Run the caller's batch-create callable and remember the handle.
     *
     * $create is a zero-argument callable that returns the provider's batch
     * object - typically fn () => $client->batches->create(...). We call it,
     * store what it returns, and start the deadline clock. We never inspect the
     * payload it built; the handle is opaque to us except for the questions the
     * poll/result callables ask of it.
     *
     * Throwing from $create is the caller's own error and is left untouched - the
     * batch never started, so there is nothing for us to guard.
     *
     * @param callable(): mixed $create
     * @return mixed the handle
     */
    public function submit(callable $create): mixed
    {
        if ($this->handle !== null) {
            throw new BatchJobError(
                'batchwatch: this job was already submitted - create a new '
                . '$bw->batch(...) for a second batch',
            );
        }
        $handle = $create();
        $this->handle = $handle;
        $this->submittedAt = ($this->clock)();
        return $handle;
    }

    /**
     * Block until the batch finishes, or the deadline fires.
     *
     * Returns the batch result if it completed in time, otherwise the result of
     * onDeadline(). Idempotent: a second call returns the same result without
     * re-waiting or re-reporting.
     *
     * Throws BatchJobError if called before submit().
     *
     * @return mixed
     */
    public function result(): mixed
    {
        if ($this->resolved) {
            return $this->result;
        }
        if ($this->handle === null) {
            throw new BatchJobError(
                'batchwatch: result() before submit() - call '
                . '$job->submit(fn () => $client->batches->create(...)) first',
            );
        }

        $completedInTime = $this->wait();
        if ($completedInTime && ($this->succeededFn)($this->handle)) {
            $this->result = ($this->resultOfFn)($this->handle);
            $this->reportOutcome(false);
        } else {
            $this->result = $this->fallback(!$completedInTime);
        }
        $this->resolved = true;
        return $this->result;
    }

    // ------------------------------------------------------------- the poll loop
    //
    // #179 owns the wait. The contract result() leans on is unchanged from #178:
    //
    //   wait() -> true  if the batch reached a terminal status before the
    //                   deadline (result() then asks succeeded/expired what to
    //                   do with it)
    //             false if the deadline arrived first
    //   side:  it must NOT cancel, report, or fall back. Deciding what a false
    //          means is result()'s job, so the waiting strategy stays
    //          independent of the deadline-guard policy.

    private function wait(): bool
    {
        $this->interval = $this->seedInterval();
        while (true) {
            $state = $this->pollState();
            if ($state !== PollState::RUNNING) {
                return true;
            }
            if ($this->pastDeadline()) {
                return false;
            }
            ($this->sleep)($this->sleepFor());
            $this->interval = $this->advanceInterval($this->interval);
        }
    }

    /**
     * Take one non-blocking step of the poll loop and report the state.
     *
     * The non-blocking variant (card #179): an async or worker context can drive
     * the wait itself instead of handing us a thread. Call it, read the returned
     * PollState, and - if it is RUNNING - sleep nextInterval() (which we have
     * already advanced) before the next call. result() is still the way to get
     * the value once a step returns a terminal state; this only reports where the
     * batch is.
     *
     * Unlike result() this never sleeps and never falls back - it is a single
     * question. The deadline is still honoured: once it has passed we report the
     * terminal state if the batch is terminal, otherwise RUNNING so the caller's
     * own loop can decide to stop and fall back.
     */
    public function pollOnce(): string
    {
        if ($this->handle === null) {
            throw new BatchJobError(
                'batchwatch: pollOnce() before submit() - call '
                . '$job->submit(fn () => $client->batches->create(...)) first',
            );
        }
        if ($this->interval === null) {
            $this->interval = $this->seedInterval();
        }
        $state = $this->pollState();
        if ($state === PollState::RUNNING) {
            $this->interval = $this->advanceInterval($this->interval);
        }
        return $state;
    }

    /**
     * Seconds to sleep before the next pollOnce(), jitter applied.
     *
     * Already includes the rate-limit floor and the jitter, so an async driver
     * can sleep exactly this and match the blocking loop's cadence.
     */
    public function nextInterval(): float
    {
        if ($this->interval === null) {
            $this->interval = $this->seedInterval();
        }
        return $this->sleepFor();
    }

    /**
     * How many times we have asked the batch whether it is done.
     *
     * This is the number that gets someone rate-limited, so it is exposed for a
     * caller - and a test - to assert a bound on.
     */
    public function getPollCount(): int
    {
        return $this->pollCount;
    }

    /**
     * True once the batch was seen to reach the 24h expiry.
     *
     * A distinct terminal state, never folded into a timeout.
     */
    public function expired(): bool
    {
        return $this->expiredFlag;
    }

    /**
     * True once the deadline guard has fired and the fallback was used.
     */
    public function fellBack(): bool
    {
        return $this->fellBackFlag;
    }

    /**
     * Ask the batch its state ONCE and classify it. Counts the poll.
     */
    private function pollState(): string
    {
        $this->pollCount++;
        if (!($this->pollFn)($this->handle)) {
            return PollState::RUNNING;
        }
        // Terminal. Which kind?
        if (($this->expiredFn)($this->handle)) {
            $this->expiredFlag = true;
            return PollState::EXPIRED;
        }
        if (($this->succeededFn)($this->handle)) {
            return PollState::DONE;
        }
        return PollState::FAILED;
    }

    // ---------------------------------------------------------- cadence + backoff

    /**
     * The first poll interval: p50-informed when we can, fixed otherwise.
     *
     * We spend a fraction of the model's measured p50 before the first poll - no
     * reason to poll a 40-minute-median model in the first few seconds. The read
     * fails open (measuredP50 swallows everything and returns null), so an
     * unreachable or silent batchwatch drops us to the fixed base with no
     * interruption to polling. Clamped into [floor, ceiling] so a wild p50 cannot
     * push us past either guard.
     */
    private function seedInterval(): float
    {
        $base = $this->pollBase;
        if ($this->useP50Cadence) {
            $p50 = $this->measuredP50();
            if ($p50 !== null && $p50 > 0) {
                $base = $p50 * POLL_P50_FRACTION;
            }
        }
        return $this->clamp($base);
    }

    private function advanceInterval(float $interval): float
    {
        return $this->clamp($interval * $this->pollBackoff);
    }

    private function clamp(float $interval): float
    {
        return max($this->pollFloor, min($this->pollCeiling, $interval));
    }

    /**
     * The model's measured p50 queue time in seconds, or null.
     *
     * Reuses the client's existing read of /v1/wait (waitNow) - no new route, no
     * new payload field. Fails open by construction: waitNow already swallows
     * every error and returns null when it cannot answer, and we defend once more
     * here so a malformed number can never take the poll loop down. A null means
     * "poll on the fixed schedule", never "stop polling".
     */
    private function measuredP50(): ?float
    {
        try {
            $info = $this->bw->waitNow($this->model, provider: $this->provider, mode: 'batch');
            if (!$info) {
                return null;
            }
            foreach (['p50_s', 'observed_wait_s', 'planning_wait_s'] as $key) {
                if (($info[$key] ?? null) !== null && is_numeric($info[$key])) {
                    return (float) $info[$key];
                }
            }
            return null;
        } catch (\Throwable) {
            return null;
        }
    }

    private function pastDeadline(): bool
    {
        if ($this->deadlineS === null) {
            return false;
        }
        return (($this->clock)() - $this->submittedAt) >= $this->deadlineS;
    }

    /**
     * Sleep before the next poll: jittered interval, clamped to the deadline.
     *
     * Full jitter: the actual sleep is drawn uniformly from
     * [max(floor, (1-jitter)*interval), interval]. interval is already floored
     * (it comes from clamp()), and we floor the window bottom too, so jitter can
     * spread a fleet that all submitted at once without any client ever dipping
     * under the rate-limit floor - the reason a floor alone is not enough, and
     * the floor is still the ONE guard the whole window respects. Then we clamp
     * to the deadline so a coarse interval never overshoots the guard.
     */
    private function sleepFor(): float
    {
        $interval = $this->interval ?? $this->clamp($this->pollBase);
        $low = max($this->pollFloor, $interval * (1.0 - $this->pollJitter));
        $delay = $low + ($interval - $low) * ($this->rng)();
        if ($this->deadlineS === null) {
            return $delay;
        }
        $remaining = $this->deadlineS - (($this->clock)() - $this->submittedAt);
        return max(0.0, min($delay, $remaining));
    }

    // ------------------------------------------------------------- fallback

    /**
     * Cancel the batch, run the sync fallback, report the outcome.
     *
     * Reached when the batch missed its deadline OR finished in a non-success
     * terminal state (failed / expired). Either way the caller still needs an
     * answer, so we run onDeadline and return its result.
     *
     * @return mixed
     */
    private function fallback(bool $timedOut): mixed
    {
        $this->fellBackFlag = true;
        // Best-effort cancel first, so we are not paying for a batch nobody will
        // read. A cancel failure is swallowed - the fallback matters more.
        try {
            ($this->cancelFn)($this->handle);
        } catch (\Throwable) {
            // continuing to the fallback
        }

        if ($this->onDeadline === null) {
            throw new BatchJobError(
                'batchwatch: the batch ' . whyFallback($timedOut, $this->expiredFlag)
                . ' but no onDeadline fallback was given - pass '
                . 'onDeadline: fn () => $client->chat->completions->create(...) to $bw->batch(...)',
            );
        }

        // Report BEFORE running the fallback: the outcome is already known (the
        // batch would have missed), and the report is fail-open, so it costs the
        // caller's own call nothing. Reporting after would tie our measurement to
        // how long the caller's fallback takes.
        $this->reportOutcome(true);
        return ($this->onDeadline)();
    }

    /**
     * Record the prediction outcome down the existing #101 accuracy path.
     *
     * A deadline fallback IS the server's run_sync case: "batching would have
     * missed, so running synchronously was the right call". #101 already carries
     * exactly that signal - acted_verdict=false plus the deadline_s - attached to
     * a completion measurement, which the server judges against its own measured
     * duration and rolls into /v1/accuracy. We reuse it verbatim rather than fork
     * a second reporter.
     *
     * A batch that completed in time is the run_batch hit (acted_verdict=true):
     * our guard did not need to fire, and the batch held the deadline. Reporting
     * both sides is what makes the accuracy number honest - hiding the hits would
     * inflate the miss rate.
     *
     * Failing to report must never affect the caller's job, so this rides the
     * same fail-open contract as track().
     */
    private function reportOutcome(bool $fellBack): void
    {
        try {
            $this->bw->recordJobOutcome(
                $this->model,
                $this->provider,
                !$fellBack,
                $this->deadlineS,
            );
        } catch (\Throwable) {
            // could not report job outcome - never affects the caller's job
        }
    }

    // ------------------------------------------------- partial completion (#180)

    /**
     * Split the batch into landed / failed / expired, mapped by custom_id.
     *
     * A real batch is not binary: a job of 20,000 requests can come back with
     * some landed, some failed per-request, and some never returned before the
     * 24h expiry. This is where silent data loss lives - a naive "the job
     * completed" reads all three as success. BatchResult separates them, with
     * counts and the per-request ids, so the caller can act.
     *
     * $results is the per-request outcomes the caller downloaded from THEIR
     * provider (we never fetch content). Each item is a mapping carrying a
     * custom_id and either a success or an error - the shape the OpenAI /
     * Anthropic batch output lines already have. $customIds is the full set the
     * caller SUBMITTED; any id in it that has no result line is *expired*
     * (outstanding at the 24h cutoff) - the reconciliation nobody does by hand
     * correctly. Mapping is by custom_id, never by index: provider result
     * ordering is not guaranteed, and a zip-by-index is wrong in a way that shows
     * up as mislabelled data, not as an error.
     *
     * Pass neither and we read the whole-batch terminal status off the handle
     * instead - a whole-batch expiry becomes an all-expired result, a whole-batch
     * failure an all-failed one. That is the coarse view for a provider that
     * reports no per-request lines; the per-request split is strictly better
     * where the lines exist.
     *
     * @param list<mixed>|null $results
     * @param list<string>|null $customIds
     */
    public function split(?array $results = null, ?array $customIds = null): BatchResult
    {
        return BatchResult::fromResults($this, $results, $customIds);
    }

    /**
     * Resubmit ONLY the failed subset, once, with an idempotency key.
     *
     * $resubmit is a callable the caller hands us - $resubmit($failedIds) - that
     * recreates a batch over just those ids. Same epic rule: we take the
     * callable, never the payload. We call it with the list of failed custom_ids
     * and remember the handle it returns as a fresh child job.
     *
     * Idempotent by construction: calling it twice submits ONE retry. Duplicating
     * a 20,000-request job is an expensive failure, so the key is the sorted set
     * of failed ids - a pure function of WHAT is being retried, not of when. A
     * second call with the same failure set returns the same child without
     * resubmitting; a genuinely different failure set (a later split with fewer
     * failures) is a different retry and does submit.
     *
     * Returns the child BatchJob, or null when there is nothing to retry (an
     * empty failure set is a no-op, not an empty batch).
     *
     * @param callable(list<string>): mixed $resubmit
     */
    public function retryFailed(callable $resubmit, ?BatchResult $result = null): ?BatchJob
    {
        $res = $result ?? $this->split();
        $failedIds = $res->failedIds();
        sort($failedIds);
        if (empty($failedIds)) {
            return null;
        }
        $key = implode("\0", $failedIds);
        if ($this->retries === null) {
            $this->retries = [];
        }
        if (isset($this->retries[$key])) {
            return $this->retries[$key];
        }
        $child = $this->bw->batch(
            $this->model,
            deadline: null,
            onDeadline: $this->onDeadline,
            provider: $this->provider,
        );
        $child->submit(static fn (): mixed => $resubmit(array_values($failedIds)));
        $this->retries[$key] = $child;
        return $child;
    }

    // ----------------------------------------------------------- accessors

    /**
     * @return mixed the provider's batch handle (for split's handle-status path)
     */
    public function handle(): mixed
    {
        return $this->handle;
    }

    /**
     * @param mixed $handle
     */
    public function succeeded(mixed $handle): bool
    {
        return ($this->succeededFn)($handle);
    }
}

/**
 * The split of a batch into landed / failed / expired (#180).
 *
 * A real batch is three sets, not one: requests that landed, requests that
 * failed per-request, and requests still outstanding when the 24h expiry hit.
 * Reporting only "completed" loses the last two, which is exactly where silent
 * data loss lives. This object carries the three sets, their counts, and the
 * per-request ids, and - because provider ordering is not guaranteed - is built
 * by mapping on custom_id, never by index.
 *
 * The measurement rule for a partial job (card #180 DoD 4) is documented where
 * the ingest contract lives, on the server under /v1/calls/complete "Partial
 * completion": an expiry is reported with status="expired" (NOT completed, which
 * would pollute p90 - only completed rows count in percentiles; NOT failed,
 * which would lose the "queue was slow" signal), a per-request-failed job as
 * completed with the landed count, and a clean job as completed. The client does
 * not invent a fourth reading - expired is already a first-class status value
 * the ingest routes accept.
 */
final class BatchResult
{
    private BatchJob $job;
    /** @var list<string> */
    private array $landedIds;
    /** @var list<string> */
    private array $failedIds;
    /** @var list<string> */
    private array $expiredIds;
    /** @var array<string,mixed> the caller's own result objects, keyed by custom_id */
    private array $resultsById;

    /**
     * @param list<string> $landedIds
     * @param list<string> $failedIds
     * @param list<string> $expiredIds
     * @param array<string,mixed> $resultsById
     */
    public function __construct(
        BatchJob $job,
        array $landedIds,
        array $failedIds,
        array $expiredIds,
        array $resultsById = [],
    ) {
        $this->job = $job;
        $this->landedIds = array_values($landedIds);
        $this->failedIds = array_values($failedIds);
        $this->expiredIds = array_values($expiredIds);
        $this->resultsById = $resultsById;
    }

    // ---- counts, so a caller can branch without count() on three lists --------

    public function landed(): int
    {
        return count($this->landedIds);
    }

    public function failed(): int
    {
        return count($this->failedIds);
    }

    public function expired(): int
    {
        return count($this->expiredIds);
    }

    public function total(): int
    {
        return $this->landed() + $this->failed() + $this->expired();
    }

    /** @return list<string> */
    public function landedIds(): array
    {
        return $this->landedIds;
    }

    /** @return list<string> */
    public function failedIds(): array
    {
        return $this->failedIds;
    }

    /** @return list<string> */
    public function expiredIds(): array
    {
        return $this->expiredIds;
    }

    /**
     * True only when every submitted request landed.
     *
     * No silent success: a job with anything failed or outstanding at expiry is
     * NOT complete. This is the property a caller checks before treating the
     * batch as done.
     */
    public function complete(): bool
    {
        return $this->total() > 0 && $this->failed() === 0 && $this->expired() === 0;
    }

    /**
     * The caller's own landed result for one custom_id, or null.
     *
     * The map-back the naive zip gets wrong: a lookup by id, so out-of-order
     * provider results still reach the right caller object.
     *
     * @return mixed
     */
    public function resultFor(string $customId): mixed
    {
        return $this->resultsById[$customId] ?? null;
    }

    /**
     * Build the split from per-request outcomes, or from the handle status.
     *
     * See BatchJob::split() for the argument contract. The per-request path
     * classifies each result line by whether it carries an error, treats any
     * submitted id with no line as expired, and keys the landed results by
     * custom_id. The handle-status fallback reads the whole-batch terminal state
     * for a provider that reports no lines.
     *
     * @param list<mixed>|null $results
     * @param list<string>|null $customIds
     */
    public static function fromResults(BatchJob $job, ?array $results = null, ?array $customIds = null): BatchResult
    {
        if ($results === null && $customIds === null) {
            return self::fromHandle($job);
        }

        $results = $results ?? [];
        $seen = [];          // custom_id -> the result line
        $landed = [];
        $failed = [];
        foreach ($results as $item) {
            $cid = customIdOf($item);
            if ($cid === null) {
                // A line we cannot map is not silently dropped into "landed" -
                // that would be the zip-by-index mistake in another guise. It
                // counts as failed so the caller sees the reconciliation gap.
                $failed[] = UNMAPPED_MARKER;
                continue;
            }
            $seen[$cid] = $item;
            if (isError($item)) {
                $failed[] = $cid;
            } else {
                $landed[] = $cid;
            }
        }

        // Anything submitted but never returned is outstanding at expiry.
        $submitted = $customIds ?? array_keys($seen);
        $expired = [];
        foreach ($submitted as $cid) {
            $cid = (string) $cid;
            if (!array_key_exists($cid, $seen)) {
                $expired[] = $cid;
            }
        }

        $landedReal = array_values(array_filter($landed, static fn ($c) => $c !== UNMAPPED_MARKER));
        $resultsById = [];
        foreach ($landedReal as $cid) {
            $resultsById[$cid] = $seen[$cid];
        }
        return new BatchResult($job, $landedReal, $failed, $expired, $resultsById);
    }

    /**
     * Coarse split from the whole-batch terminal status.
     *
     * For a provider that gives us no per-request lines: an expired handle is
     * all-expired, a non-success terminal handle all-failed, a success
     * all-landed. There are no ids to list at this granularity, so the sets carry
     * a single whole-batch marker each and the counts read 1/0/0-style.
     */
    private static function fromHandle(BatchJob $job): BatchResult
    {
        $handle = $job->handle();
        if (defaultExpired($handle) || $job->expired()) {
            return new BatchResult($job, [], [], [WHOLE_BATCH_MARKER]);
        }
        if ($job->succeeded($handle)) {
            return new BatchResult($job, [WHOLE_BATCH_MARKER], [], []);
        }
        return new BatchResult($job, [], [WHOLE_BATCH_MARKER], []);
    }
}
