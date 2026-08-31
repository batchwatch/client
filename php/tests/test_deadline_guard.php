<?php

declare(strict_types=1);

// The deadline guard (#178): shift a job to sync when it hits the deadline.
//
// The high-level $bw->batch(...) job takes two callables - the batch-create and
// the synchronous fallback - and runs them itself. If the batch does not finish
// by the deadline, the guard cancels it, runs the fallback, returns that result,
// and reports the outcome down the existing #101 accuracy path.
//
// The tests use a FAKE batch handle we control, so we can make a batch that never
// completes (the deadline must fire) or completes on the Nth poll (it must not).
// The outcome report lands on the real loopback server the other tests use, so we
// assert it on the bytes the server actually received.

require_once __DIR__ . '/Harness.php';
require_once __DIR__ . '/TestHelper.php';

use Batchwatch\BatchJobError;
use Batchwatch\Client;

use function Batchwatch\defaultPoll;
use function Batchwatch\seconds;

/**
 * A provider batch handle we can drive.
 *
 * completesAfter poll calls with a status the client reads as done; until then
 * it reports in_progress. cancel() records that it was called, matching the
 * $handle->cancel() shape the default cancel hook duck-types against.
 */
final class FakeBatch
{
    public string $id = 'batch_test_0001';
    public bool $cancelled = false;
    private int $polls = 0;

    public function __construct(private ?int $completesAfter = null, private string $finalStatus = 'completed')
    {
    }

    public function status(): string
    {
        if ($this->cancelled) {
            return 'cancelled';
        }
        if ($this->completesAfter !== null && $this->polls >= $this->completesAfter) {
            return $this->finalStatus;
        }
        return 'in_progress';
    }

    public function poll(): bool
    {
        // The default poll hook reads status; count the reads so a test can say
        // "finish on the 2nd look".
        $this->polls++;
        return defaultPoll(['status' => $this->status()]);
    }

    public function cancel(): void
    {
        $this->cancelled = true;
    }
}

/**
 * The last completion measurement body the server received (PATCH /v1/calls/c_),
 * or null.
 *
 * @return array<string,mixed>|null
 */
function lastOutcome(FakeServer $server): ?array
{
    $patches = $server->callsTo('/v1/calls/c_', 'PATCH');
    return empty($patches) ? null : $patches[count($patches) - 1]['body'];
}

$h = new Harness('deadline_guard');

// --------------------------------------------------------------- duration parse

$h->test('deadline parses duration strings', function (Harness $t): void {
    $t->assertEquals(900.0, seconds('15m'));
    $t->assertEquals(21600.0, seconds('6h'));
    $t->assertEquals(30.0, seconds('30s'));
    $t->assertEquals(172800.0, seconds('2d'));
    $t->assertNull(seconds(null));               // no deadline -> no guard
});

$h->test('an unparseable deadline is no guard, not a guess', function (Harness $t): void {
    // Rule #30: we will not blow a deadline the caller never actually set.
    $t->assertNull(seconds('fifteen minutes'));
    $t->assertNull(seconds(''));
});

// ------------------------------------------------------------ completes in time

$h->test('completes in time returns the batch result, no fallback', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $bw = new Client(baseUrl: $s->url, timeout: 2.0);
        $batch = new FakeBatch(completesAfter: 1);      // done on the first poll

        $fallbackRan = 0;
        $onDeadline = function () use (&$fallbackRan) {
            $fallbackRan++;
            return 'SYNC RESULT';
        };

        $job = $bw->batch('gpt-5.6-sol', deadline: '15m', onDeadline: $onDeadline,
            options: ['poll' => fn ($handle) => $handle->poll()]);
        $job->submit(fn () => $batch);
        $result = $job->result();

        $t->assertTrue($result === $batch, 'should hand back the completed batch handle');
        $t->assertEquals(0, $fallbackRan, 'the fallback ran when the batch was fine');
        $t->assertFalse($batch->cancelled, 'cancelled a batch that completed in time');
        $t->assertFalse($job->fellBack());
    } finally {
        $s->close();
    }
});

$h->test('completes in time reports a run_batch hit', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $bw = new Client(baseUrl: $s->url, timeout: 2.0);
        $batch = new FakeBatch(completesAfter: 1);

        $job = $bw->batch('gpt-5.6-sol', deadline: '15m', onDeadline: fn () => 'SYNC',
            options: ['poll' => fn ($handle) => $handle->poll()]);
        $job->submit(fn () => $batch);
        $job->result();
        $t->assertTrue($bw->flush(timeout: 5.0));

        $body = lastOutcome($s);
        $t->assertNotNull($body, 'no outcome reported - the test proves nothing');
        $t->assertTrue($body['acted_verdict'] === true);
        $t->assertEquals(900.0, (float) $body['deadline_s']);
    } finally {
        $s->close();
    }
});

// ------------------------------------------------------------------- deadline

$h->test('deadline fires: cancels, runs fallback, returns its result', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $bw = new Client(baseUrl: $s->url, timeout: 2.0);
        $batch = new FakeBatch(completesAfter: null);   // never completes

        // A tiny deadline and a tiny poll interval so the test is fast; the guard
        // clamps the sleep to the deadline, so this returns in well under a second.
        $job = $bw->batch('gpt-5.6-sol', deadline: '0.2s',
            onDeadline: fn () => 'SYNC FALLBACK RESULT',
            options: ['pollInterval' => 0.05, 'poll' => fn ($handle) => $handle->poll()]);
        $job->submit(fn () => $batch);
        $result = $job->result();

        $t->assertEquals('SYNC FALLBACK RESULT', $result, 'did not return the fallback');
        $t->assertTrue($batch->cancelled, 'the batch was not cancelled on fallback');
        $t->assertTrue($job->fellBack());
    } finally {
        $s->close();
    }
});

$h->test('deadline fallback reports a run_sync outcome', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $bw = new Client(baseUrl: $s->url, timeout: 2.0);
        $batch = new FakeBatch(completesAfter: null);

        $job = $bw->batch('gpt-5.6-sol', deadline: '0.2s', onDeadline: fn () => 'SYNC',
            options: ['pollInterval' => 0.05, 'poll' => fn ($handle) => $handle->poll()]);
        $job->submit(fn () => $batch);
        $job->result();
        $t->assertTrue($bw->flush(timeout: 5.0));

        $body = lastOutcome($s);
        $t->assertNotNull($body, 'no outcome reported on fallback');
        $t->assertTrue($body['acted_verdict'] === false, 'a fallback is a run_sync outcome');
        $t->assertEquals(0.2, (float) $body['deadline_s'], 'the deadline the guard used is reported');
    } finally {
        $s->close();
    }
});

$h->test('a failed batch falls back too', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $bw = new Client(baseUrl: $s->url, timeout: 2.0);
        $batch = new FakeBatch(completesAfter: 1, finalStatus: 'failed');

        $job = $bw->batch('gpt-5.6-sol', deadline: '15m', onDeadline: fn () => 'SYNC AFTER FAIL',
            options: ['poll' => fn ($handle) => $handle->poll()]);
        $job->submit(fn () => $batch);
        $result = $job->result();

        $t->assertEquals('SYNC AFTER FAIL', $result);
        $t->assertTrue($job->fellBack());
    } finally {
        $s->close();
    }
});

// --------------------------------------------------------------------- misuse

$h->test('result before submit is a loud error', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $bw = new Client(baseUrl: $s->url, timeout: 2.0);
        $job = $bw->batch('gpt-5.6-sol', deadline: '15m', onDeadline: fn () => 'X');
        $t->assertThrows(BatchJobError::class, fn () => $job->result());
    } finally {
        $s->close();
    }
});

$h->test('deadline with no fallback is a loud error', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $bw = new Client(baseUrl: $s->url, timeout: 2.0);
        $batch = new FakeBatch(completesAfter: null);

        $job = $bw->batch('gpt-5.6-sol', deadline: '0.1s', onDeadline: null,
            options: ['pollInterval' => 0.02, 'poll' => fn ($handle) => $handle->poll()]);
        $job->submit(fn () => $batch);
        $t->assertThrows(BatchJobError::class, fn () => $job->result());
    } finally {
        $s->close();
    }
});

$h->test('a second submit is a loud error', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $bw = new Client(baseUrl: $s->url, timeout: 2.0);
        $job = $bw->batch('gpt-5.6-sol', onDeadline: fn () => 'X');
        $job->submit(fn () => new FakeBatch(completesAfter: 1));
        $t->assertThrows(BatchJobError::class, fn () => $job->submit(fn () => new FakeBatch(completesAfter: 1)));
    } finally {
        $s->close();
    }
});

// ------------------------------------------------------------------ idempotency

$h->test('result is idempotent', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $bw = new Client(baseUrl: $s->url, timeout: 2.0);
        $batch = new FakeBatch(completesAfter: null);

        $fallback = 0;
        $onDeadline = function () use (&$fallback) {
            $fallback++;
            return 'SYNC';
        };

        $job = $bw->batch('gpt-5.6-sol', deadline: '0.2s', onDeadline: $onDeadline,
            options: ['pollInterval' => 0.05, 'poll' => fn ($handle) => $handle->poll()]);
        $job->submit(fn () => $batch);
        $first = $job->result();
        $second = $job->result();

        $t->assertEquals('SYNC', $first);
        $t->assertEquals('SYNC', $second);
        $t->assertEquals(1, $fallback, 'the fallback ran twice - result() re-ran');
    } finally {
        $s->close();
    }
});

// ------------------------------------------------------------- no payload leaks

$h->test('the job never sends the payload', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $bw = new Client(baseUrl: $s->url, timeout: 2.0);

        $create = function () {
            // A realistic provider call the client never inspects. If any of this
            // leaked, it would show up in what the server received.
            $payload = ['messages' => [['role' => 'user', 'content' => 'SECRET-PROMPT-DO-NOT-LEAK']]];
            unset($payload);
            return new FakeBatch(completesAfter: null);
        };

        $job = $bw->batch('gpt-5.6-sol', deadline: '0.2s',
            onDeadline: fn () => 'SECRET-FALLBACK-RESULT',
            options: ['pollInterval' => 0.05, 'poll' => fn ($handle) => $handle->poll()]);
        $job->submit($create);
        $job->result();
        $t->assertTrue($bw->flush(timeout: 5.0));

        $received = $s->everythingReceived();
        $t->assertNotContains('SECRET-PROMPT-DO-NOT-LEAK', $received);
        $t->assertNotContains('SECRET-FALLBACK-RESULT', $received);
        // positive control: the model DID go out, so this test is not vacuous.
        $t->assertContains('gpt-5.6-sol', $received);
    } finally {
        $s->close();
    }
});

$h->test('the default cancel and poll duck-type a plain object', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $bw = new Client(baseUrl: $s->url, timeout: 2.0);
        $batch = new FakeBatch(completesAfter: null);   // status() + cancel() only

        // No poll/cancel given: the defaults must work against a handle that just
        // carries a status and a cancel(). FakeBatch exposes status() as a method;
        // the default poll reads a status PROPERTY, so we still wire poll here to
        // read the driveable status. cancel() is left to the DEFAULT hook.
        $job = $bw->batch('gpt-5.6-sol', deadline: '0.2s', onDeadline: fn () => 'SYNC',
            options: ['pollInterval' => 0.05, 'poll' => fn ($handle) => $handle->poll()]);
        $job->submit(fn () => $batch);
        $result = $job->result();

        $t->assertEquals('SYNC', $result);
        $t->assertTrue($batch->cancelled, 'the default cancel hook did not fire');
    } finally {
        $s->close();
    }
});

exit($h->run());
