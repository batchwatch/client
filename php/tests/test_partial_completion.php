<?php

declare(strict_types=1);

// Partial completion (#180): landed / failed / expired, mapped by custom_id.
//
// A real batch is not binary. A job of 20,000 requests comes back with some
// landed, some failed per-request, and some never returned before the 24h expiry
// - and the gap between "the job completed" and "all 20,000 came back" is where
// silent data loss lives. $job->split() separates the three, mapped to the
// caller's own objects by custom_id (never by index), and retryFailed() resubmits
// only the failed subset, once.
//
// Fixtures cover all three shapes; the ordering test must fail against a
// zip-by-index implementation; retryFailed() is proven idempotent; and no expired
// job ever reports as complete.

require_once __DIR__ . '/Harness.php';
require_once __DIR__ . '/TestHelper.php';

use Batchwatch\Client;

// A provider batch output line is {custom_id, response|error}. These build the
// three shapes the card names.

/** @return array<string,mixed> */
function ok(string $cid, string $value = 'ok'): array
{
    return ['custom_id' => $cid, 'response' => ['status_code' => 200, 'body' => $value], 'error' => null];
}

/** @return array<string,mixed> */
function err(string $cid, string $msg = 'boom'): array
{
    return ['custom_id' => $cid, 'response' => null, 'error' => ['message' => $msg]];
}

/** @return array<string,mixed> */
function httpErr(string $cid, int $code = 500): array
{
    return ['custom_id' => $cid, 'response' => ['status_code' => $code], 'error' => null];
}

/**
 * A plain provider handle with a status PROPERTY - the shape the default poll /
 * succeeded / expired hooks duck-type against.
 */
final class DummyHandle
{
    public string $id = 'batch_partial';

    public function __construct(public string $status = 'completed')
    {
    }
}

/**
 * @return array{0: Client, 1: \Batchwatch\BatchJob}
 */
function partialJob(FakeServer $s, ?DummyHandle $handle = null): array
{
    $bw = new Client(baseUrl: $s->url, timeout: 2.0);
    $job = $bw->batch('gpt-5.6-sol', onDeadline: fn () => 'SYNC', options: [
        'poll' => fn ($h) => true,
        'useP50Cadence' => false,
    ]);
    $job->submit(fn () => $handle ?? new DummyHandle());
    return [$bw, $job];
}

$h = new Harness('partial_completion');

// ---------------------------------------------------------- shape 1: fully landed

$h->test('fully landed is complete', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        [, $job] = partialJob($s);
        $submitted = ['r-1', 'r-2', 'r-3'];
        $results = [ok('r-1'), ok('r-2'), ok('r-3')];

        $res = $job->split(results: $results, customIds: $submitted);
        $t->assertEquals(3, $res->landed());
        $t->assertEquals(0, $res->failed());
        $t->assertEquals(0, $res->expired());
        $t->assertTrue($res->complete());
        $ids = $res->landedIds();
        sort($ids);
        $t->assertEquals(['r-1', 'r-2', 'r-3'], $ids);
    } finally {
        $s->close();
    }
});

// ------------------------------------------------ shape 2: partial per-request fail

$h->test('partial with per-request failures splits landed from failed', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        [, $job] = partialJob($s);
        $submitted = ['r-1', 'r-2', 'r-3', 'r-4'];
        // Both an error field and a non-2xx status_code count as failed.
        $results = [ok('r-1'), err('r-2'), httpErr('r-3', 429), ok('r-4')];

        $res = $job->split(results: $results, customIds: $submitted);
        $t->assertEquals(2, $res->landed());
        $t->assertEquals(2, $res->failed());
        $t->assertEquals(0, $res->expired());
        $landed = $res->landedIds();
        sort($landed);
        $t->assertEquals(['r-1', 'r-4'], $landed);
        $failed = $res->failedIds();
        sort($failed);
        $t->assertEquals(['r-2', 'r-3'], $failed);
        $t->assertFalse($res->complete(), 'a job with failures reported complete');
    } finally {
        $s->close();
    }
});

// ------------------------------------------------------ shape 3: expired outstanding

$h->test('expired with work outstanding is never complete', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        [, $job] = partialJob($s);
        $submitted = ['r-1', 'r-2', 'r-3', 'r-4', 'r-5'];
        // Only 1-3 came back before the 24h cutoff; 4 and 5 are outstanding.
        $results = [ok('r-1'), ok('r-2'), err('r-3')];

        $res = $job->split(results: $results, customIds: $submitted);
        $t->assertEquals(2, $res->landed());
        $t->assertEquals(1, $res->failed());
        $t->assertEquals(2, $res->expired());
        $expired = $res->expiredIds();
        sort($expired);
        $t->assertEquals(['r-4', 'r-5'], $expired);
        $t->assertFalse($res->complete(), 'an expired job reported as complete - silent loss');
        $t->assertEquals(5, $res->total(), 'the split lost requests');
    } finally {
        $s->close();
    }
});

// ------------------------------------------------------------------- ordering

$h->test('out-of-order results map to the right caller objects', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        [, $job] = partialJob($s);
        $submitted = ['alpha', 'beta', 'gamma'];
        // Results come back in a DIFFERENT order, each body naming its true owner.
        $results = [
            ok('gamma', 'BODY-FOR-GAMMA'),
            ok('alpha', 'BODY-FOR-ALPHA'),
            ok('beta', 'BODY-FOR-BETA'),
        ];

        $res = $job->split(results: $results, customIds: $submitted);

        // The map-back is by id: each caller object gets ITS body, not the one
        // that happened to sit at its submit index.
        $t->assertEquals('BODY-FOR-ALPHA', $res->resultFor('alpha')['response']['body']);
        $t->assertEquals('BODY-FOR-BETA', $res->resultFor('beta')['response']['body']);
        $t->assertEquals('BODY-FOR-GAMMA', $res->resultFor('gamma')['response']['body']);

        // The zip-by-index bug would map submitted[0]='alpha' to results[0]=gamma.
        $t->assertTrue(
            $res->resultFor('alpha')['response']['body'] !== 'BODY-FOR-GAMMA',
            'zip-by-index mapping: alpha got gamma\'s result',
        );
    } finally {
        $s->close();
    }
});

$h->test('a zip-by-index baseline would get it wrong (negative control)', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        $submitted = ['alpha', 'beta', 'gamma'];
        $results = [
            ok('gamma', 'BODY-FOR-GAMMA'),
            ok('alpha', 'BODY-FOR-ALPHA'),
            ok('beta', 'BODY-FOR-BETA'),
        ];
        // The mistake the SDK must not make:
        $zipMap = array_combine($submitted, $results);
        $t->assertEquals('BODY-FOR-GAMMA', $zipMap['alpha']['response']['body'],
            'fixture no longer exercises the ordering bug');

        // The SDK does it right:
        [, $job] = partialJob($s);
        $res = $job->split(results: $results, customIds: $submitted);
        $t->assertEquals('BODY-FOR-ALPHA', $res->resultFor('alpha')['response']['body']);
    } finally {
        $s->close();
    }
});

// -------------------------------------------------------- retryFailed

$h->test('retryFailed resubmits only the failed subset', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        [, $job] = partialJob($s);
        $submitted = ['r-1', 'r-2', 'r-3'];
        $results = [ok('r-1'), err('r-2'), err('r-3')];
        $res = $job->split(results: $results, customIds: $submitted);

        $got = [];
        $resubmit = function (array $failedIds) use (&$got) {
            $got = array_values($failedIds);
            return new DummyHandle();
        };

        $child = $job->retryFailed($resubmit, $res);
        $t->assertNotNull($child);
        sort($got);
        $t->assertEquals(['r-2', 'r-3'], $got, 'retried the wrong subset');
        $t->assertFalse(in_array('r-1', $got, true), 'retried a request that landed');
    } finally {
        $s->close();
    }
});

$h->test('retryFailed is idempotent: two calls, one retry', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        [, $job] = partialJob($s);
        $submitted = ['r-1', 'r-2', 'r-3'];
        $results = [ok('r-1'), err('r-2'), err('r-3')];
        $res = $job->split(results: $results, customIds: $submitted);

        $n = 0;
        $resubmit = function (array $failedIds) use (&$n) {
            $n++;
            return new DummyHandle();
        };

        $first = $job->retryFailed($resubmit, $res);
        $second = $job->retryFailed($resubmit, $res);

        $t->assertEquals(1, $n, 'retryFailed submitted more than once');
        $t->assertTrue($first === $second, 'a second retryFailed made a different child');
    } finally {
        $s->close();
    }
});

$h->test('retryFailed with nothing failed is a no-op', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        [, $job] = partialJob($s);
        $submitted = ['r-1', 'r-2'];
        $results = [ok('r-1'), ok('r-2')];
        $res = $job->split(results: $results, customIds: $submitted);

        $n = 0;
        $resubmit = function (array $failedIds) use (&$n) {
            $n++;
            return new DummyHandle();
        };

        $child = $job->retryFailed($resubmit, $res);
        $t->assertNull($child);
        $t->assertEquals(0, $n, 'submitted an empty retry batch');
    } finally {
        $s->close();
    }
});

$h->test('a different failure set is a different retry', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        [, $job] = partialJob($s);

        $resA = $job->split(results: [ok('r-1'), err('r-2')], customIds: ['r-1', 'r-2']);
        $resB = $job->split(results: [err('r-3'), err('r-4')], customIds: ['r-3', 'r-4']);

        $n = 0;
        $resubmit = function (array $failedIds) use (&$n) {
            $n++;
            return new DummyHandle();
        };

        $job->retryFailed($resubmit, $resA);
        $job->retryFailed($resubmit, $resB);
        $t->assertEquals(2, $n, 'a different failure set was wrongly deduped');
    } finally {
        $s->close();
    }
});

// ------------------------------------------------- handle-status fallback (coarse)

$h->test('split from handle status when no lines are given', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        [, $job] = partialJob($s, new DummyHandle(status: 'expired'));
        $res = $job->split();   // no results, no custom_ids
        $t->assertEquals(1, $res->expired());
        $t->assertEquals(0, $res->landed());
        $t->assertFalse($res->complete());
    } finally {
        $s->close();
    }
});

$h->test('split from a completed handle is landed', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        [, $job] = partialJob($s, new DummyHandle(status: 'completed'));
        $res = $job->split();
        $t->assertEquals(1, $res->landed());
        $t->assertTrue($res->complete());
    } finally {
        $s->close();
    }
});

// --------------------------------------------------------------- no payload leak

$h->test('split and retry never send the payload', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer();
    try {
        [$bw, $job] = partialJob($s);
        $submitted = ['r-1', 'r-2'];
        $results = [ok('r-1', 'SECRET-RESULT-BODY'), err('r-2')];
        $res = $job->split(results: $results, customIds: $submitted);

        $resubmit = function (array $failedIds) {
            $secret = ['prompt' => 'SECRET-RETRY-PROMPT'];
            unset($secret);
            return new DummyHandle();
        };

        $child = $job->retryFailed($resubmit, $res);
        // Resolve the child so it actually contacts batchwatch (reports the
        // outcome of the retried batch) - that is the path a leak would ride on.
        $child->result();
        $t->assertTrue($bw->flush(timeout: 5.0));

        $received = $s->everythingReceived();
        $t->assertNotContains('SECRET-RESULT-BODY', $received);
        $t->assertNotContains('SECRET-RETRY-PROMPT', $received);
        // positive control: resolving the child DID report a job outcome for the
        // model, so batchwatch was genuinely called - the test is not vacuous.
        $t->assertContains('gpt-5.6-sol', $received);
    } finally {
        $s->close();
    }
});

exit($h->run());
