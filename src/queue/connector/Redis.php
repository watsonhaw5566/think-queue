<?php
// +----------------------------------------------------------------------
// | ThinkPHP [ WE CAN DO IT JUST THINK IT ]
// +----------------------------------------------------------------------
// | Copyright (c) 2006-2015 http://thinkphp.cn All rights reserved.
// +----------------------------------------------------------------------
// | Licensed ( http://www.apache.org/licenses/LICENSE-2.0 )
// +----------------------------------------------------------------------
// | Author: yunwuxin <448901948@qq.com>
// +----------------------------------------------------------------------

namespace think\queue\connector;

use Closure;
use Exception;
use RedisException;
use RuntimeException;
use think\helper\Str;
use think\queue\Connector;
use think\queue\InteractsWithTime;
use think\queue\job\Redis as RedisJob;

class Redis extends Connector
{
    use InteractsWithTime;

    /**
     * Redis 客户端实例（原生 \Redis 对象或带重连逻辑的匿名类）。
     *
     * @var \Redis|object
     */
    protected object $redis;

    protected string $default;

    protected ?int $retryAfter = 60;

    protected ?int $blockFor = null;

    /**
     * Detect "connection went away" or other recoverable Redis errors.
     */
    public static function isRecoverableRedisError(RedisException $e): bool
    {
        $message = strtolower($e->getMessage());

        return Str::contains($message, [
            'went away',
            'connection lost',
            'connection refused',
            'connection reset',
            'broken pipe',
            'timeout',
            'econnreset',
        ]);
    }

    /**
     * Safely call DISCARD — ignores "ERR DISCARD without MULTI" when
     * the connection is not actually in MULTI state. Used by
     * transactional operations (WATCH/MULTI/EXEC) after a failure.
     */
    private function discardMulti(): void
    {
        try {
            $this->redis->discard();
        } catch (RedisException $e) {
            // "ERR DISCARD without MULTI" or connection gone — both OK.
        }
    }

    public function __construct($redis, string $default = 'default', int $retryAfter = 60, ?int $blockFor = null)
    {
        $this->redis      = $redis;
        $this->default    = $default;
        $this->retryAfter = $retryAfter;
        $this->blockFor   = $blockFor;
    }

    /**
     * @param array<string, mixed> $config
     * @throws Exception When the Redis extension is not available.
     */
    public static function __make(array $config): self
    {
        if (!extension_loaded('redis')) {
            throw new Exception('redis 扩展未安装');
        }

        $redis = new class($config) {
            /** @var array<string, mixed> */
            protected array $config;

            protected ?\Redis $client = null;

            /**
             * @param array<string, mixed> $config
             */
            public function __construct(array $config)
            {
                $this->config = $config;
                $this->client = $this->createClient();
            }

            protected function createClient(): \Redis
            {
                $config = $this->config;
                $host   = (string) ($config['host'] ?? '127.0.0.1');
                $port   = (int) ($config['port'] ?? 6379);
                $timeout = (float) ($config['timeout'] ?? 5);
                $persistent = (bool) ($config['persistent'] ?? false);
                $password = $config['password'] ?? '';
                $select   = (int) ($config['select'] ?? 0);

                $client = new \Redis;
                $connected = $persistent
                    ? @$client->pconnect($host, $port, $timeout)
                    : @$client->connect($host, $port, $timeout);

                if (!$connected) {
                    throw new RuntimeException(
                        sprintf('Unable to connect to Redis server at %s:%d', $host, $port)
                    );
                }

                if ('' !== $password) {
                    $client->auth($password);
                }

                if (0 !== $select) {
                    $client->select($select);
                }

                return $client;
            }

            /**
             * Magic method proxy — transparently reconnects on transient failures
             * and retries the original command exactly once.
             *
             * @param array<int, mixed> $arguments
             * @return mixed
             */
            public function __call(string $name, array $arguments): mixed
            {
                try {
                    return $this->client !== null
                        ? call_user_func_array([$this->client, $name], $arguments)
                        : call_user_func_array([$this->createClient(), $name], $arguments);
                } catch (RedisException $e) {
                    if (!Redis::isRecoverableRedisError($e)) {
                        throw $e;
                    }

                    // Reconnect and retry the same command exactly once.
                    $this->client = $this->createClient();

                    return call_user_func_array([$this->client, $name], $arguments);
                }
            }
        };

        return new self(
            $redis,
            (string) ($config['queue'] ?? 'default'),
            (int) ($config['retry_after'] ?? 60),
            isset($config['block_for']) ? (int) $config['block_for'] : null
        );
    }

    public function size(?string $queue = null): int
    {
        $queue = $this->getQueue($queue);

        return $this->withRedisRetry(function () use ($queue): int {
            return (int) $this->redis->lLen($queue)
                + (int) $this->redis->zCard("{$queue}:delayed")
                + (int) $this->redis->zCard("{$queue}:reserved");
        });
    }

    public function push(object|string $job, mixed $data = '', ?string $queue = null): mixed
    {
        return $this->pushRaw($this->createPayload($job, $data), $queue);
    }

    public function pushRaw(string $payload, ?string $queue = null, array $options = []): mixed
    {
        return $this->withRedisRetry(function () use ($queue, $payload): ?string {
            if ($this->redis->rPush($this->getQueue($queue), $payload)) {
                $decoded = json_decode($payload, true);
                return is_array($decoded) ? ($decoded['id'] ?? null) : null;
            }
            return null;
        });
    }

    public function later(\DateTimeInterface|int $delay, object|string $job, mixed $data = '', ?string $queue = null): mixed
    {
        return $this->laterRaw($delay, $this->createPayload($job, $data), $queue);
    }

    /**
     * @param \DateTimeInterface|int $delay
     */
    protected function laterRaw(\DateTimeInterface|int $delay, string $payload, ?string $queue = null): mixed
    {
        return $this->withRedisRetry(function () use ($queue, $delay, $payload): ?string {
            if ($this->redis->zadd(
                $this->getQueue($queue) . ':delayed',
                $this->availableAt($delay),
                $payload
            )) {
                $decoded = json_decode($payload, true);
                return is_array($decoded) ? ($decoded['id'] ?? null) : null;
            }
            return null;
        });
    }

    public function pop(?string $queue = null): ?RedisJob
    {
        $prefixed = $this->getQueue($queue);

        $this->migrate($prefixed);

        $nextJob = $this->retrieveNextJob($prefixed);

        if ($nextJob === null) {
            return null;
        }

        return new RedisJob(
            $this->app,
            $this,
            $nextJob['job'],
            $nextJob['reserved'],
            $this->connection,
            $queue ?? $this->default
        );
    }

    /**
     * Migrate any delayed or expired jobs onto the primary queue.
     */
    protected function migrate(string $queue): void
    {
        $this->migrateExpiredJobs($queue . ':delayed', $queue);

        if (null !== $this->retryAfter) {
            $this->migrateExpiredJobs($queue . ':reserved', $queue);
        }
    }

    /**
     * Move expired jobs from a delayed/reserved sorted set to the main list.
     *
     * Uses WATCH + MULTI/EXEC with a retry loop to safely handle concurrent
     * modifications by other workers.
     */
    public function migrateExpiredJobs(string $from, string $to, bool $attempt = true): void
    {
        $this->withRedisRetry(function () use ($from, $to): void {
            $maxAttempts = 3;

            for ($attemptCount = 0; $attemptCount < $maxAttempts; $attemptCount++) {
                $this->redis->watch($from);

                $jobs = $this->redis->zRangeByScore($from, '-inf', (string) $this->currentTime());

                if (empty($jobs)) {
                    $this->redis->unwatch();
                    return;
                }

                $jobCount = count($jobs);

                $this->redis->multi();
                try {
                    $this->redis->zRemRangeByRank($from, 0, $jobCount - 1);

                    // Push in chunks to avoid stack overflow / buffer limits.
                    for ($i = 0; $i < $jobCount; $i += 100) {
                        $chunk = array_slice($jobs, $i, 100);
                        $this->redis->rPush($to, ...$chunk);
                    }

                    $result = $this->redis->exec();

                    if (false === $result) {
                        // Another client modified `$from`; back off and retry.
                        usleep(100000 * ($attemptCount + 1));
                        continue;
                    }

                    return;
                } catch (RedisException $e) {
                    try {
                        $this->redis->discard();
                    } catch (RedisException $discardException) {
                        // discard() may throw if we're not in MULTI — ignore.
                    }
                    throw $e;
                }
            }
        });
    }

    /**
     * Retrieve the next job from the queue using a two-phase pop with
     * rollback. We deliberately do NOT use WATCH because lPop runs
     * outside any transaction — a lost race would otherwise drop the
     * popped job. On zAdd failure we push the raw body back to the
     * queue head to avoid losing it.
     *
     * @return array{job: string, reserved: string}|null
     */
    protected function retrieveNextJob(string $queue): ?array
    {
        if (null !== $this->blockFor) {
            return $this->blockingPop($queue);
        }

        $reservedKey = $queue . ':reserved';
        $availableAt = $this->availableAt($this->retryAfter ?? 60);

        $rawBody = $this->withRedisRetry(function () use ($queue): ?string {
            $result = $this->redis->lPop($queue);
            if ($result === false || $result === null) {
                return null;
            }
            return (string) $result;
        });

        if ($rawBody === null) {
            return null;
        }

        $decoded = json_decode($rawBody, true);
        if (!is_array($decoded)) {
            // payload 损坏且无法修复：移到 failed 集合避免无限循环。
            try {
                $this->redis->zAdd($queue . ':failed', $this->currentTime(), $rawBody);
            } catch (RedisException $e) {
                // Redis 不可用 — 至少不要让 worker 崩溃。
            }
            return null;
        }

        $decoded['attempts'] = (int) ($decoded['attempts'] ?? 0) + 1;
        $reservedPayload = json_encode($decoded, JSON_UNESCAPED_UNICODE);

        try {
            $reservedOk = $this->withRedisRetry(function () use ($reservedKey, $availableAt, $reservedPayload): bool {
                return (bool) $this->redis->zAdd($reservedKey, $availableAt, $reservedPayload);
            });

            if (!$reservedOk) {
                $this->redis->lPush($queue, $rawBody);
                return null;
            }
        } catch (RedisException $e) {
            try {
                $this->redis->lPush($queue, $rawBody);
            } catch (RedisException $pushError) {
                // 回写也失败 — 交由上层重试，不二次 throw。
            }
            return null;
        }

        return ['job' => $rawBody, 'reserved' => $reservedPayload];
    }

    /**
     * Retrieve the next job by blocking-pop. BLPOP cannot run inside
     * MULTI, so we split into two steps. If zAdd fails we push the
     * raw body back to the queue head to avoid losing the job.
     * Corrupted payloads are moved to `:failed` to avoid tight loops.
     *
     * @return array{job: string, reserved: string}|null
     */
    protected function blockingPop(string $queue): ?array
    {
        $reservedKey = $queue . ':reserved';
        $availableAt = $this->availableAt($this->retryAfter ?? 60);

        $rawBody = $this->withRedisRetry(function () use ($queue): ?string {
            $result = $this->redis->blpop($queue, (int) $this->blockFor);
            if (empty($result) || !is_array($result) || !isset($result[1]) || !is_string($result[1])) {
                return null;
            }
            return $result[1];
        });

        if ($rawBody === null) {
            return null;
        }

        $decoded = json_decode($rawBody, true);
        if (!is_array($decoded)) {
            // payload 损坏且无法修复：移到 failed 集合避免无限循环。
            try {
                $this->redis->zAdd($queue . ':failed', $this->currentTime(), $rawBody);
            } catch (RedisException $e) {
                // Redis 不可用 — 至少不要让 worker 崩溃。
            }
            return null;
        }

        $decoded['attempts'] = (int) ($decoded['attempts'] ?? 0) + 1;
        $reservedPayload = json_encode($decoded, JSON_UNESCAPED_UNICODE);

        try {
            $reservedOk = $this->withRedisRetry(function () use ($reservedKey, $availableAt, $reservedPayload): bool {
                return (bool) $this->redis->zAdd($reservedKey, $availableAt, $reservedPayload);
            });

            if (!$reservedOk) {
                $this->redis->lPush($queue, $rawBody);
                return null;
            }
        } catch (RedisException $e) {
            try {
                $this->redis->lPush($queue, $rawBody);
            } catch (RedisException $pushError) {
                // 回写也失败 — 交由上层重试，不二次 throw。
            }
            return null;
        }

        return ['job' => $rawBody, 'reserved' => $reservedPayload];
    }

    public function deleteReserved(string $queue, RedisJob $job): void
    {
        $this->withRedisRetry(function () use ($queue, $job): void {
            $this->redis->zRem(
                $this->getQueue($queue) . ':reserved',
                $job->getReservedJob()
            );
        });
    }

    public function deleteAndRelease(string $queue, RedisJob $job, int $delay): void
    {
        $prefixed    = $this->getQueue($queue);
        $reserved    = $job->getReservedJob();
        $reservedKey = $prefixed . ':reserved';
        $delayedKey   = $prefixed . ':delayed';
        $availableAt  = $this->availableAt($delay);

        $this->withRedisRetry(function () use ($reservedKey, $delayedKey, $reserved, $availableAt): void {
            for ($attempt = 0; $attempt < 3; $attempt++) {
                $this->redis->watch($reservedKey);

                $score = $this->redis->zScore($reservedKey, $reserved);
                if ($score === false || $score === null) {
                    $this->redis->unwatch();
                    return;
                }

                try {
                    $this->redis->multi();
                    $this->redis->zRem($reservedKey, $reserved);
                    $this->redis->zAdd($delayedKey, $availableAt, $reserved);
                    $execResult = $this->redis->exec();
                } catch (RedisException $e) {
                    $this->discardMulti();
                    throw $e;
                }

                if ($execResult === false) {
                    continue;
                }

                return;
            }
        });
    }

    /**
     * Wrap a Redis operation with automatic retry on transient failures.
     * Callers that use MULTI/EXEC should call `discardMulti` inside the
     * operation's catch block, as we intentionally do not perform a
     * blanket DISCARD here (it would throw on non-MULTI connections).
     *
     * @template T
     * @param callable(): T $operation
     * @return T
     */
    protected function withRedisRetry(callable $operation): mixed
    {
        return $this->retry(
            $operation,
            static fn (\Throwable $e): bool => $e instanceof RedisException && self::isRecoverableRedisError($e),
        );
    }

    /**
     * @return array<string, mixed>
     */
    protected function createPayloadArray(object|string $job, mixed $data = ''): array
    {
        return array_merge(parent::createPayloadArray($job, $data), [
            'id'       => $this->getRandomId(),
            'attempts' => 0,
        ]);
    }

    protected function getRandomId(): string
    {
        if (function_exists('random_bytes')) {
            try {
                return bin2hex(random_bytes(16));
            } catch (\Exception $e) {
                // Fall through to Str::random.
            }
        }

        return Str::random(32);
    }

    protected function getQueue(?string $queue): string
    {
        $name = $queue ?? $this->default;
        return "{queues:{$name}}";
    }
}