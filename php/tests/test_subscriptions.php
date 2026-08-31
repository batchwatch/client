<?php

declare(strict_types=1);

// Subscribing to outcome alerts from the client.
//
// The server route is per-key: all three calls carry the caller's Bearer token,
// and without a key there is no one to bind the subscription to. That is why
// THESE methods do NOT fail open like the measurement path - they throw a clear
// BatchwatchAuthError, so a user who thinks he subscribed is not left silently
// without one.
//
// The response shapes are the documented contract on /v1/subscriptions: POST
// returns the created row (with a plaintext secret ONLY when the server made it
// up itself), GET wraps the list in {"subscriptions": [...]}, DELETE answers
// {id, revoked}.

require_once __DIR__ . '/Harness.php';
require_once __DIR__ . '/TestHelper.php';

use Batchwatch\BatchwatchAuthError;
use Batchwatch\Client;

const GENERATED_SECRET = 'whsec_the_server_made_this_one_up_once';

$h = new Harness('subscriptions');

$h->test('subscribe POSTs the path and body and returns the row', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer(responses: [
        '/v1/subscriptions' => [
            'id' => 5, 'channel' => 'webhook', 'target' => 'https://example.com/hook',
            'providers' => ['openai'], 'models' => null, 'min_severity' => 'severe',
            'created_at' => 111, 'has_secret' => true,
            'secret' => GENERATED_SECRET,
            'secret_note' => 'stored encrypted; shown only here and never again',
        ],
    ]);
    try {
        $bw = new Client(baseUrl: $s->url, token: 'tk_test', timeout: 2.0);
        $r = $bw->subscribe('webhook', 'https://example.com/hook',
            providers: 'openai', minSeverity: 'severe');

        // We got the row back - including the one-time secret the server generated.
        $t->assertNotNull($r);
        $t->assertEquals(5, $r['id']);
        $t->assertEquals(GENERATED_SECRET, $r['secret']);

        $calls = $s->callsTo('/v1/subscriptions', 'POST');
        $t->assertCount(1, $calls, 'exactly one subscription was not POSTed');
        $k = $calls[0];
        $t->assertEquals('/v1/subscriptions', $k['path']);
        $t->assertEquals('Bearer tk_test', $k['headers']['authorization'] ?? null);
        // The body is built ONLY from the fields that are not null.
        $t->assertEquals([
            'channel' => 'webhook',
            'target' => 'https://example.com/hook',
            'providers' => 'openai',
            'min_severity' => 'severe',
        ], $k['body']);
        $t->assertFalse(array_key_exists('secret', $k['body']), 'sent secret we were not given');
        $t->assertFalse(array_key_exists('models', $k['body']), 'sent null models');
    } finally {
        $s->close();
    }
});

$h->test('subscribe slack without a secret sends no secret field', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer(responses: [
        '/v1/subscriptions' => [
            'id' => 6, 'channel' => 'slack', 'target' => 'https://hooks.slack.com/x',
            'providers' => null, 'models' => null, 'min_severity' => null,
            'created_at' => 222, 'has_secret' => false,
        ],
    ]);
    try {
        $bw = new Client(baseUrl: $s->url, token: 'tk_test', timeout: 2.0);
        $r = $bw->subscribe('slack', 'https://hooks.slack.com/x');

        $t->assertEquals('slack', $r['channel']);
        $t->assertTrue($r['has_secret'] === false);

        $k = $s->callsTo('/v1/subscriptions', 'POST')[0];
        $t->assertEquals(['channel' => 'slack', 'target' => 'https://hooks.slack.com/x'], $k['body']);
    } finally {
        $s->close();
    }
});

$h->test('subscriptions unwraps the list and returns it', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer(responses: [
        '/v1/subscriptions' => ['subscriptions' => [
            ['id' => 1, 'channel' => 'webhook', 'target' => 'https://a.example/h',
                'providers' => null, 'models' => null, 'min_severity' => null,
                'created_at' => 1, 'last_ok_at' => null, 'fail_streak' => 0, 'has_secret' => true],
            ['id' => 2, 'channel' => 'slack', 'target' => 'https://hooks.slack.com/y',
                'providers' => ['openai'], 'models' => null, 'min_severity' => 'degraded',
                'created_at' => 2, 'last_ok_at' => 9, 'fail_streak' => 0, 'has_secret' => false],
        ]],
    ]);
    try {
        $bw = new Client(baseUrl: $s->url, token: 'tk_test', timeout: 2.0);
        $subs = $bw->subscriptions();

        // The method unwraps {"subscriptions": [...]} and returns the list itself.
        $t->assertCount(2, $subs);
        $t->assertEquals([1, 2], array_map(fn ($x) => $x['id'], $subs));

        $calls = $s->callsTo('/v1/subscriptions', 'GET');
        $t->assertCount(1, $calls);
        $t->assertEquals('Bearer tk_test', $calls[0]['headers']['authorization'] ?? null);
    } finally {
        $s->close();
    }
});

$h->test('subscriptions returns an empty list when there are none', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer(responses: ['/v1/subscriptions' => ['subscriptions' => []]]);
    try {
        $bw = new Client(baseUrl: $s->url, token: 'tk_test', timeout: 2.0);
        $t->assertEquals([], $bw->subscriptions());
    } finally {
        $s->close();
    }
});

$h->test('unsubscribe DELETEs by id', function (Harness $t): void {
    cleanEnv();
    $s = new FakeServer(responses: ['/v1/subscriptions/7' => ['id' => 7, 'revoked' => true]]);
    try {
        $bw = new Client(baseUrl: $s->url, token: 'tk_test', timeout: 2.0);
        $r = $bw->unsubscribe(7);

        $t->assertEquals(['id' => 7, 'revoked' => true], $r);
        $calls = $s->callsTo('/v1/subscriptions/7', 'DELETE');
        $t->assertCount(1, $calls, 'exactly one DELETE was not sent');
        $t->assertEquals('/v1/subscriptions/7', $calls[0]['path']);
        $t->assertEquals('Bearer tk_test', $calls[0]['headers']['authorization'] ?? null);
    } finally {
        $s->close();
    }
});

$h->test('without a token all three throw BatchwatchAuthError and make NO call', function (Harness $t): void {
    cleanEnv();
    // No silent no-op: without a key the subscription would be a lie, so we say it.
    $s = new FakeServer();
    try {
        $bw = new Client(baseUrl: $s->url, timeout: 2.0); // no token
        $t->assertNull($bw->token());

        $t->assertThrows(BatchwatchAuthError::class, fn () => $bw->subscribe('webhook', 'https://example.com/hook'));
        $t->assertThrows(BatchwatchAuthError::class, fn () => $bw->subscriptions());
        $t->assertThrows(BatchwatchAuthError::class, fn () => $bw->unsubscribe(7));

        // The error fell before any network call reached the server.
        $t->assertCount(0, $s->calls(), 'a network call was made despite no token');
    } finally {
        $s->close();
    }
});

exit($h->run());
