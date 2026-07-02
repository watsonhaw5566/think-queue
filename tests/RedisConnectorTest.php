<?php

namespace think\test\queue;

use Mockery as m;
use Mockery\MockInterface;
use Redis;
use RedisException;
use think\queue\connector\Redis as RedisQueue;
use think\queue\job\Redis as RedisJob;

class RedisConnectorTest extends TestCase
{
    /** @var Redis|MockInterface */
    protected $redis;

    protected function setUp(): void
    {
        parent::setUp();
        // shouldIgnoreMissing: 未显式声明的方法默认返回 null，
        // 让我们可以专注于被测行为而不被 migrate 等辅助方法干扰。
        $this->redis = m::mock(Redis::class)->shouldIgnoreMissing();
    }

    public function testPushProperlyPushesJobOntoRedis()
    {
        $this->redis->shouldReceive('rPush')->atLeast()->once()
            ->with('{queues:default}', m::type('string'))
            ->andReturn(1);

        $connector = new RedisQueue($this->redis);
        $connector->setApp($this->app);
        $connector->push('foo', ['data']);
        $this->addToAssertionCount(1);
    }

    /**
     * 非空队列应返回 RedisJob：lPop + zAdd(MULTI/EXEC) 序列
     * 替代了原先的 Lua 脚本。
     */
    public function testPopReturnsReservedRedisJob()
    {
        $payload = json_encode(['job' => 'foo', 'data' => ['data']]);

        $this->redis->shouldReceive('lPop')->atLeast()->once()
            ->with('{queues:default}')
            ->andReturn($payload);

        $this->redis->shouldReceive('multi')->atLeast()->once();
        // 宽松匹配：只要 zAdd 被调用至少一次就行
        $this->redis->shouldReceive('zAdd')->atLeast()->once();
        $this->redis->shouldReceive('exec')->atLeast()->once()->andReturn([1]);

        $connector = new RedisQueue($this->redis);
        $connector->setApp($this->app);
        $result = $connector->pop();

        $this->assertInstanceOf(RedisJob::class, $result);
    }

    /**
     * lPop 返回 false/null 表示队列空，pop 应返回 null。
     */
    public function testPopReturnsNullWhenQueueEmpty()
    {
        $this->redis->shouldReceive('lPop')->atLeast()->once()
            ->with('{queues:default}')
            ->andReturn(false);

        $connector = new RedisQueue($this->redis);
        $connector->setApp($this->app);
        $result = $connector->pop();

        $this->assertNull($result);
    }

    /**
     * EXEC 返回 false 表示并发冲突。connector 内部应自动重试
     * 最多 3 次。此处仅验证重试期间的多次 lPop/multi/exec。
     */
    public function testPopRetriesOnWatchConflict()
    {
        $payload = json_encode(['job' => 'foo', 'data' => ['data']]);

        $this->redis->shouldReceive('lPop')->atLeast(2)
            ->with('{queues:default}')
            ->andReturn($payload);

        $this->redis->shouldReceive('multi')->atLeast(2);
        $this->redis->shouldReceive('zAdd')->atLeast(2);
        // 第一次 exec 失败，第二次成功
        $this->redis->shouldReceive('exec')->andReturn(false, [1]);

        $connector = new RedisQueue($this->redis);
        $connector->setApp($this->app);
        $result = $connector->pop();

        $this->assertInstanceOf(RedisJob::class, $result);
    }

    /**
     * deleteAndRelease 路径：zScore 检查存在性，然后 MULTI/EXEC
     * 执行 zRem + zAdd。
     */
    public function testDeleteAndReleaseMovesJobToDelayedQueue()
    {
        $reservedPayload = json_encode(['job' => 'foo', 'data' => []]);

        $this->redis->shouldReceive('zScore')->atLeast()->once()
            ->with('{queues:default}:reserved', $reservedPayload)
            ->andReturn(100);

        $this->redis->shouldReceive('multi')->atLeast()->once();
        $this->redis->shouldReceive('zRem')->atLeast()->once()
            ->with('{queues:default}:reserved', $reservedPayload);
        $this->redis->shouldReceive('zAdd')->atLeast()->once();
        $this->redis->shouldReceive('exec')->atLeast()->once()->andReturn([1, 1]);

        $connector = new RedisQueue($this->redis);
        $connector->setApp($this->app);

        $job = m::mock(RedisJob::class);
        $job->shouldReceive('getReservedJob')->andReturn($reservedPayload);

        $connector->deleteAndRelease('default', $job, 10);
        $this->addToAssertionCount(1);
    }

    /**
     * 任务已不存在（zScore 返回 false）时应直接返回，不做
     * MULTI/EXEC 操作。
     */
    public function testDeleteAndReleaseSkipsWhenJobMissing()
    {
        $reservedPayload = json_encode(['job' => 'foo', 'data' => []]);

        $this->redis->shouldReceive('zScore')->atLeast()->once()
            ->with('{queues:default}:reserved', $reservedPayload)
            ->andReturn(false);

        $this->redis->shouldReceive('multi')->never();
        $this->redis->shouldReceive('exec')->never();

        $connector = new RedisQueue($this->redis);
        $connector->setApp($this->app);

        $job = m::mock(RedisJob::class);
        $job->shouldReceive('getReservedJob')->andReturn($reservedPayload);

        $connector->deleteAndRelease('default', $job, 10);
        $this->addToAssertionCount(1);
    }

    /**
     * Redis 连接断开时 withRedisRetry 应自动重试。
     */
    public function testWithRedisRetryRecoversFromConnectionError()
    {
        $e = new RedisException('Connection went away');

        $firstCall = true;
        $this->redis->shouldReceive('rPush')->atLeast(2)
            ->with('{queues:default}', m::type('string'))
            ->andReturnUsing(function () use ($e, &$firstCall) {
                if ($firstCall) {
                    $firstCall = false;
                    throw $e;
                }
                return 1;
            });

        $connector = new RedisQueue($this->redis);
        $connector->setApp($this->app);
        $connector->push('foo', ['data']);
        $this->addToAssertionCount(1);
    }

    public function testDeleteReservedCallsZRem()
    {
        $this->redis->shouldReceive('zRem')->atLeast()->once()
            ->with('{queues:default}:reserved', 'payload')
            ->andReturn(1);

        $connector = new RedisQueue($this->redis);
        $connector->setApp($this->app);

        $job = m::mock(RedisJob::class);
        $job->shouldReceive('getReservedJob')->andReturn('payload');

        $connector->deleteReserved('default', $job);
        $this->addToAssertionCount(1);
    }

    /**
     * isRecoverableRedisError 能正确识别连接类和非连接类异常。
     */
    public function testIsRecoverableRedisErrorDetectsConnectionIssues()
    {
        $this->assertTrue(RedisQueue::isRecoverableRedisError(
            new RedisException('Connection went away')
        ));
        $this->assertTrue(RedisQueue::isRecoverableRedisError(
            new RedisException('Connection reset by peer')
        ));
        $this->assertTrue(RedisQueue::isRecoverableRedisError(
            new RedisException('Read timeout on Redis')
        ));
        $this->assertFalse(RedisQueue::isRecoverableRedisError(
            new RedisException('ERR unknown command')
        ));
        $this->assertFalse(RedisQueue::isRecoverableRedisError(
            new RedisException('WRONGTYPE Operation against a key holding the wrong kind of value')
        ));
    }
}