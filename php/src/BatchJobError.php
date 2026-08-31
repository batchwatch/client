<?php

declare(strict_types=1);

namespace Batchwatch;

/**
 * Thrown for a misuse of the job API that we must not paper over.
 *
 * The measurement path fails open, because a lost telemetry call must never
 * stand in the way of the caller's job. The job path is different: it IS the
 * caller's job. If we cannot run it as asked - no submit before a result, no
 * fallback to fall back to, a second submit on a job already submitted - a
 * silent no-op would strand the caller waiting on a result that never comes.
 * So we say it out loud instead. Its own file, so PSR-4 can autoload it if a
 * caller wants to catch it by name.
 */
final class BatchJobError extends \RuntimeException
{
}
