<?php

declare(strict_types=1);

// The poll loop (#179): backoff, jitter, a rate-limit floor, p50 cadence.
//
// The client owns the wait so the caller does not rewrite the same sleep/backoff
// loop everyone else does. result() polls with exponential backoff and jitter,
// never faster than a rate-limit floor, never slower than a ceiling, and seeds
// the first interval from the model's own measured p50 when batchwatch can tell
// us one.
//
// These tests pin the SCHEDULE with a fake clock, a fake sleep and a fake rng -
// no real sleeps at all - so the poll count for an N-minute job is deterministic
// and asserted. The cadence, the no-data fallback and the fail-open path each get
// their own test, and expiry is proven a distinct terminal state.

require_once __DIR__ . '/Harness.php';
require_once __DIR__ . '/TestHelper.php';

use Batchwatch\BatchJobError;
use Batchwatch\Client;
use Batchwatch\PollState;

use function Batchwatch\defaultPoll;

/**
 * A monotonic clock we advance ourselves. sleep() moves it forward.
 *
 * The job reads time only through now() and sleep() (its clock / sleep seams),
 * so a test that owns both owns the whole schedule with no real time passing.
 */
final class FakeClock
{
    public float $t = 0.0;
    /** @var list<float> every interval the loop actually slept */
    public array $sleeps = [];

    public function now(): float
    {
        return $this->t;
    }

    public function sleep(float $s): void
    {
        $this->sleeps[] = $s;
        $this->t += $s;
    }
}

/**
 * A handle that turns terminal after a fixed number of POLLS.
 *
 * Unlike wall-clock completion, it completes on the Nth *look*, so with a fake
 * clock we can say "the batch finishes after 6 polls" and count exactly how many
 * requests a real provider would have seen.
 */
final class SteppingBatch
{
    public string $id = 'batch_test_poll';
    public bool $cancelled = false;
    private int $polls = 0;

    public function __construct(private int $doneAfter, private string $final = 'completed')
    {
    }

    public function status(): string
    {
        if ($this->cancelled) {
            return 'cancelled';
        }
        return $this->polls >= $this->doneAfter ? $this->final : 'in_progress';
    }

    public function poll(): bool
    {
        $this->polls++;
        // Duck-type via a synthetic handle carrying the current status string.
        return defaultPoll(['status' => $this->status()]);
    }

    public function cancel(): void
    {
        $this->cancelled = true;
    }
}

/**
 * A job wired to the fake clock/sleep/rng and the stepping batch.
 *
 * rng defaults to 1.0 - full jitter draws the TOP of the window, i.e. the
 * un-jittered interval - so a schedule test is not fighting randomness. A
 * separate test drives rng to prove the jitter window itself.
 *
 * @param array<string,mixed> $opts
 * @return array{0: Client, 1: \Batchwatch\BatchJob}
 */
function makeJob(FakeServer $s, SteppingBatch $batch, FakeClock $clock, array $opts = []): array
{
    $bw = new Client(baseUrl: $s->url, timeout: 2.0);
    // The fake's status is a driveable METHOD (PHP cannot expose a computed
    // property the way Python's @property does), so we wire the poll / succeeded
    // / expired hooks to read it - exactly the single field the built-in hooks
    // read off a property. This keeps the fake faithful without a stale property.
    $options = array_merge([
        'clock' => fn () => $clock->now(),
        'sleep' => fn (float $x) => $clock->sleep($x),
        'rng' => fn () => 1.0,
        'poll' => fn ($h) => $batch->poll(),
        'cancel' => fn ($h) => $batch->cancel(),
        'succeeded' => fn ($h) => in_array($batch->status(), \Batchwatch\SUCCESS_STATUSES, true),
        'expired' => fn ($h) => in_array($batch->status(), \Batchwatch\EXPIRED_STATUSES, true),
        'useP50Cadence' => false,
    ], $opts);
    $deadline = $options['deadline'] ?? null;
    $onDeadline = $options['onDeadline'] ?? null;
    unset($options['deadline'], $options['onDeadline']);
    $job = $bw->batch('gpt-5.6-sol', deadline: $deadline, onDeadline: $onDeadline, options: $options);
    $job->submit(fn () => $batch);
    return [$bw, $job];
}

$h = new Harness('poll_loop');

// ------------------------------------------------------------------ backoff shape

$h->test('the interval backs off exponentially from the base', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $clock = new FakeClock();
        $batch = new SteppingBatch(doneAfter: 6);   // completes on the 6th poll
        [, $job] = makeJob($s, $batch, $clock, [
            'pollBase' => 10.0, 'pollFloor' => 1.0, 'pollCeiling' => 100.0,
            'pollBackoff' => 2.0, 'pollJitter' => 0.0,
        ]);
        $job->result();

        // 5 misses before the 6th poll succeeds -> 5 sleeps, doubling and clamped.
        $t->assertEquals([10.0, 20.0, 40.0, 80.0, 100.0], $clock->sleeps);
        $t->assertEquals(6, $job->getPollCount());
    } finally {
        $s->close();
    }
});

$h->test('the floor is a rate-limit guard and never polls faster', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $clock = new FakeClock();
        $batch = new SteppingBatch(doneAfter: 4);
        // Ask for a 0.2s base against a 5s floor: the floor must win.
        [, $job] = makeJob($s, $batch, $clock, [
            'pollBase' => 0.2, 'pollFloor' => 5.0, 'pollCeiling' => 300.0,
            'pollBackoff' => 2.0, 'pollJitter' => 0.0,
        ]);
        $job->result();

        $t->assertTrue(min($clock->sleeps) >= 5.0, 'polled faster than the floor');
        $t->assertEquals(5.0, $clock->sleeps[0], 'base below the floor was not clamped up');
    } finally {
        $s->close();
    }
});

$h->test('the ceiling bounds a long wait so the rate does not run away', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $clock = new FakeClock();
        $batch = new SteppingBatch(doneAfter: 8);
        [, $job] = makeJob($s, $batch, $clock, [
            'pollBase' => 10.0, 'pollFloor' => 1.0, 'pollCeiling' => 40.0,
            'pollBackoff' => 2.0, 'pollJitter' => 0.0,
        ]);
        $job->result();

        $t->assertTrue(max($clock->sleeps) <= 40.0, 'interval blew past the ceiling');
        // Once it reaches the ceiling it stays there.
        $t->assertEquals(40.0, $clock->sleeps[count($clock->sleeps) - 1]);
    } finally {
        $s->close();
    }
});

$h->test('the poll count for a long job is bounded and asserted', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $clock = new FakeClock();
        // A batch that never completes on its own; a deadline ends the wait.
        $batch = new SteppingBatch(doneAfter: 1_000_000_000);
        [, $job] = makeJob($s, $batch, $clock, [
            'deadline' => '24h', 'onDeadline' => fn () => 'SYNC',
            'pollBase' => 30.0, 'pollFloor' => 5.0, 'pollCeiling' => 900.0,
            'pollBackoff' => 2.0, 'pollJitter' => 0.0,
        ]);
        $job->result();

        // 24h at a 900s (15min) ceiling is at most ~96 polls, not 86,400.
        $t->assertTrue($job->getPollCount() < 120, 'poll count is rate-limit territory');
        $t->assertTrue($job->fellBack(), 'the deadline should have ended the wait');
    } finally {
        $s->close();
    }
});

// --------------------------------------------------------------------- jitter

$h->test('full jitter spreads the interval across its window', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $clockLo = new FakeClock();
        $batchLo = new SteppingBatch(doneAfter: 2);
        [, $jobLo] = makeJob($s, $batchLo, $clockLo, [
            'rng' => fn () => 0.0,
            'pollBase' => 20.0, 'pollFloor' => 1.0, 'pollCeiling' => 300.0, 'pollJitter' => 0.5,
        ]);
        $jobLo->result();

        $clockHi = new FakeClock();
        $batchHi = new SteppingBatch(doneAfter: 2);
        [, $jobHi] = makeJob($s, $batchHi, $clockHi, [
            'rng' => fn () => 1.0,
            'pollBase' => 20.0, 'pollFloor' => 1.0, 'pollCeiling' => 300.0, 'pollJitter' => 0.5,
        ]);
        $jobHi->result();

        // base 20, jitter 0.5 -> window [10, 20]. rng 0 -> 10, rng 1 -> 20.
        $t->assertEquals(10.0, $clockLo->sleeps[0]);
        $t->assertEquals(20.0, $clockHi->sleeps[0]);
        $t->assertTrue($clockLo->sleeps[0] < $clockHi->sleeps[0], 'jitter did not spread the tick');
    } finally {
        $s->close();
    }
});

$h->test('no jitter gives the exact interval', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $clock = new FakeClock();
        $batch = new SteppingBatch(doneAfter: 3);
        [, $job] = makeJob($s, $batch, $clock, [
            'pollBase' => 7.0, 'pollFloor' => 1.0, 'pollCeiling' => 300.0,
            'pollBackoff' => 3.0, 'pollJitter' => 0.0,
        ]);
        $job->result();
        $t->assertEquals([7.0, 21.0], $clock->sleeps);
    } finally {
        $s->close();
    }
});

// ------------------------------------------------------------------ p50 cadence

$h->test('cadence is seeded from the measured p50', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer(responses: ['/v1/wait' => ['p50_s' => 2400.0]]);
    try {
        $clock = new FakeClock();
        $batch = new SteppingBatch(doneAfter: 2);
        $bw = new Client(baseUrl: $s->url, timeout: 2.0);
        $job = $bw->batch('gpt-5.6-sol', options: [
            'clock' => fn () => $clock->now(), 'sleep' => fn ($x) => $clock->sleep($x),
            'rng' => fn () => 1.0, 'poll' => fn ($hh) => $batch->poll(),
            'succeeded' => fn ($hh) => in_array($batch->status(), \Batchwatch\SUCCESS_STATUSES, true),
            'expired' => fn ($hh) => in_array($batch->status(), \Batchwatch\EXPIRED_STATUSES, true),
            'pollBase' => 5.0, 'pollFloor' => 5.0, 'pollCeiling' => 3600.0,
            'pollJitter' => 0.0, 'useP50Cadence' => true,
        ]);
        $job->submit(fn () => $batch);
        $job->result();

        // POLL_P50_FRACTION is 0.5 -> first interval 1200s, not the 5s base.
        $t->assertEquals(1200.0, $clock->sleeps[0]);
        $t->assertTrue($clock->sleeps[0] > 5.0, 'cadence ignored the measured p50');
    } finally {
        $s->close();
    }
});

$h->test('no measurement falls back to the fixed base', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer(responses: ['/v1/wait' => ['verdict' => 'insufficient_data']]);
    try {
        $clock = new FakeClock();
        $batch = new SteppingBatch(doneAfter: 2);
        $bw = new Client(baseUrl: $s->url, timeout: 2.0);
        $job = $bw->batch('gpt-5.6-sol', options: [
            'clock' => fn () => $clock->now(), 'sleep' => fn ($x) => $clock->sleep($x),
            'rng' => fn () => 1.0, 'poll' => fn ($hh) => $batch->poll(),
            'succeeded' => fn ($hh) => in_array($batch->status(), \Batchwatch\SUCCESS_STATUSES, true),
            'expired' => fn ($hh) => in_array($batch->status(), \Batchwatch\EXPIRED_STATUSES, true),
            'pollBase' => 8.0, 'pollFloor' => 5.0, 'pollCeiling' => 300.0,
            'pollJitter' => 0.0, 'useP50Cadence' => true,
        ]);
        $job->submit(fn () => $batch);
        $job->result();

        $t->assertEquals(8.0, $clock->sleeps[0], 'no-data path did not use the fixed base');
    } finally {
        $s->close();
    }
});

$h->test('fail-open: unreachable batchwatch still polls on the fallback schedule', function (Harness $t): void {
    cleanEnv();
    $clock = new FakeClock();
    $batch = new SteppingBatch(doneAfter: 3);
    // base_url points nowhere -> waitNow() returns null -> fixed base.
    $bw = new Client(baseUrl: closedPort(), timeout: 0.3);
    $job = $bw->batch('gpt-5.6-sol', options: [
        'clock' => fn () => $clock->now(), 'sleep' => fn ($x) => $clock->sleep($x),
        'rng' => fn () => 1.0, 'poll' => fn ($hh) => $batch->poll(),
        'succeeded' => fn ($hh) => in_array($batch->status(), \Batchwatch\SUCCESS_STATUSES, true),
        'expired' => fn ($hh) => in_array($batch->status(), \Batchwatch\EXPIRED_STATUSES, true),
        'pollBase' => 12.0, 'pollFloor' => 5.0, 'pollCeiling' => 300.0,
        'pollBackoff' => 2.0, 'pollJitter' => 0.0, 'useP50Cadence' => true,
    ]);
    $job->submit(fn () => $batch);
    $result = $job->result();

    $t->assertTrue($result === $batch, 'the poll loop stopped when p50 was unreadable');
    $t->assertEquals([12.0, 24.0], $clock->sleeps, 'did not poll on the fallback schedule');
});

// ------------------------------------------------------------------ expiry

$h->test('expiry is a distinct terminal state, not a timeout', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $clock = new FakeClock();
        $batch = new SteppingBatch(doneAfter: 1, final: 'expired');
        $bw = new Client(baseUrl: $s->url, timeout: 2.0);
        $job = $bw->batch('gpt-5.6-sol', onDeadline: fn () => 'SYNC', options: [
            'clock' => fn () => $clock->now(), 'sleep' => fn ($x) => $clock->sleep($x),
            'poll' => fn ($hh) => $batch->poll(),
            'succeeded' => fn ($hh) => in_array($batch->status(), \Batchwatch\SUCCESS_STATUSES, true),
            'expired' => fn ($hh) => in_array($batch->status(), \Batchwatch\EXPIRED_STATUSES, true),
            'useP50Cadence' => false,
        ]);
        $job->submit(fn () => $batch);

        $state = $job->pollOnce();
        $t->assertEquals(PollState::EXPIRED, $state, 'expiry read as the wrong state');
        $t->assertTrue($job->expired());

        // Through result(): an expired batch falls back (still needs an answer),
        // but the expiry flag is set so the caller can tell it from a timeout.
        $result = $job->result();
        $t->assertEquals('SYNC', $result);
        $t->assertTrue($job->expired(), 'expiry flag lost after result()');
    } finally {
        $s->close();
    }
});

$h->test('a failed batch is not flagged expired', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $clock = new FakeClock();
        $batch = new SteppingBatch(doneAfter: 1, final: 'failed');
        $bw = new Client(baseUrl: $s->url, timeout: 2.0);
        $job = $bw->batch('gpt-5.6-sol', onDeadline: fn () => 'SYNC', options: [
            'clock' => fn () => $clock->now(), 'sleep' => fn ($x) => $clock->sleep($x),
            'poll' => fn ($hh) => $batch->poll(),
            'succeeded' => fn ($hh) => in_array($batch->status(), \Batchwatch\SUCCESS_STATUSES, true),
            'expired' => fn ($hh) => in_array($batch->status(), \Batchwatch\EXPIRED_STATUSES, true),
            'useP50Cadence' => false,
        ]);
        $job->submit(fn () => $batch);

        $t->assertEquals(PollState::FAILED, $job->pollOnce());
        $t->assertFalse($job->expired(), 'a plain failure was mislabelled as expiry');
    } finally {
        $s->close();
    }
});

// --------------------------------------------------------- non-blocking variant

$h->test('pollOnce drives the loop without a thread', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $clock = new FakeClock();
        $batch = new SteppingBatch(doneAfter: 3);
        [, $job] = makeJob($s, $batch, $clock, [
            'pollBase' => 10.0, 'pollFloor' => 1.0, 'pollCeiling' => 300.0,
            'pollBackoff' => 2.0, 'pollJitter' => 0.0,
        ]);

        $seen = [];
        $intervals = [];
        for ($i = 0; $i < 5; $i++) {
            $state = $job->pollOnce();
            $seen[] = $state;
            if ($state !== PollState::RUNNING) {
                break;
            }
            $intervals[] = $job->nextInterval();
        }

        $t->assertEquals([PollState::RUNNING, PollState::RUNNING, PollState::DONE], $seen);
        // next_interval backed off between the two RUNNING steps, and NO real
        // sleep happened - the driver owns the waiting.
        $t->assertEquals([20.0, 40.0], $intervals);
        $t->assertCount(0, $clock->sleeps, 'pollOnce slept - it must never block');
        $t->assertTrue($job->result() === $batch);
    } finally {
        $s->close();
    }
});

$h->test('pollOnce before submit is a loud error', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $bw = new Client(baseUrl: $s->url, timeout: 2.0);
        $job = $bw->batch('gpt-5.6-sol', onDeadline: fn () => 'X');
        $t->assertThrows(BatchJobError::class, fn () => $job->pollOnce());
    } finally {
        $s->close();
    }
});

// --------------------------------------------------------------- no payload leak

$h->test('the poll loop never sends the payload', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer(responses: ['/v1/wait' => ['p50_s' => 60.0]]);
    try {
        $clock = new FakeClock();
        $holder = new stdClass();

        $create = function () use (&$holder) {
            $payload = ['messages' => [['role' => 'user', 'content' => 'SECRET-POLL-PROMPT']]];
            unset($payload);
            $holder->b = new SteppingBatch(doneAfter: 2);
            return $holder->b;
        };

        $bw = new Client(baseUrl: $s->url, timeout: 2.0);
        $job = $bw->batch('gpt-5.6-sol', options: [
            'clock' => fn () => $clock->now(), 'sleep' => fn ($x) => $clock->sleep($x),
            'rng' => fn () => 1.0, 'poll' => fn ($hh) => $holder->b->poll(),
            'succeeded' => fn ($hh) => in_array($holder->b->status(), \Batchwatch\SUCCESS_STATUSES, true),
            'expired' => fn ($hh) => in_array($holder->b->status(), \Batchwatch\EXPIRED_STATUSES, true),
            'useP50Cadence' => true, 'pollJitter' => 0.0,
        ]);
        $job->submit($create);
        $job->result();
        $t->assertTrue($bw->flush(timeout: 5.0));

        $received = $s->everythingReceived();
        $t->assertNotContains('SECRET-POLL-PROMPT', $received);
        // positive control: the model DID go out (on the /v1/wait cadence read).
        $t->assertContains('gpt-5.6-sol', $received);
    } finally {
        $s->close();
    }
});

exit($h->run());
