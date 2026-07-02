<?php

namespace think\test\queue;

use Mockery as m;
use Mockery\MockInterface;
use TencentCloud\Common\CommonClient;
use think\queue\connector\Cmq as CmqQueue;
use think\queue\job\Cmq as CmqJob;

class CmqConnectorTest extends TestCase
{
    /** @var CommonClient|MockInterface */
    protected $client;

    protected function setUp(): void
    {
        parent::setUp();
        $this->client = m::mock(CommonClient::class)->shouldIgnoreMissing();
    }

    public function testPushProperlySendsMessageToCmq()
    {
        $this->client->shouldReceive('callJson')->once()
            ->with(
                'SendCmqMsg',
                m::on(function (array $params): bool {
                    $this->assertSame('default', $params['QueueName']);
                    $this->assertNotEmpty($params['MsgContent']);
                    $this->assertSame(0, $params['DelaySeconds']);
                    return true;
                })
            )
            ->andReturn(['MsgId' => 'msg-12345']);

        $connector = new CmqQueue($this->client);
        $connector->setApp($this->app);

        $result = $connector->push('foo', ['data' => 'bar']);
        $this->assertSame('msg-12345', $result);
    }

    public function testLaterUsesDelaySeconds()
    {
        $this->client->shouldReceive('callJson')->once()
            ->with(
                'SendCmqMsg',
                m::on(function (array $params): bool {
                    $this->assertSame(60, $params['DelaySeconds'] ?? null);
                    return true;
                })
            )
            ->andReturn(['MsgId' => 'msg-later']);

        $connector = new CmqQueue($this->client);
        $connector->setApp($this->app);

        $connector->later(60, 'foo', []);
        $this->addToAssertionCount(1);
    }

    public function testPopReturnsCmqJobWhenMessageAvailable()
    {
        $payload = json_encode(['job' => 'foo', 'data' => ['data' => 'bar']]);

        $this->client->shouldReceive('callJson')->once()
            ->with(
                'ReceiveCmqMsg',
                m::on(function (array $params): bool {
                    $this->assertSame('default', $params['QueueName']);
                    return true;
                })
            )
            ->andReturn([
                'MsgBody'       => $payload,
                'ReceiptHandle' => 'handle-abc',
            ]);

        $connector = new CmqQueue($this->client);
        $connector->setApp($this->app);

        $job = $connector->pop();

        $this->assertInstanceOf(CmqJob::class, $job);
        $this->assertSame($payload, $job->getRawBody());
        $this->assertSame('handle-abc', $job->getReceiptHandle());
    }

    public function testPopReturnsNullWhenEmpty()
    {
        $this->client->shouldReceive('callJson')->once()
            ->with('ReceiveCmqMsg', m::any())
            ->andReturn(['MsgBody' => null, 'ReceiptHandle' => null]);

        $connector = new CmqQueue($this->client);
        $connector->setApp($this->app);

        $this->assertNull($connector->pop());
    }

    public function testPopReturnsNullOnTransientError()
    {
        $this->client->shouldReceive('callJson')->once()
            ->with('ReceiveCmqMsg', m::any())
            ->andThrow(new \RuntimeException('no message available'));

        $connector = new CmqQueue($this->client);
        $connector->setApp($this->app);

        $this->assertNull($connector->pop());
    }

    public function testDeleteMessageUsesReceiptHandle()
    {
        $this->client->shouldReceive('callJson')->once()
            ->with(
                'DeleteCmqMsg',
                m::on(function (array $params): bool {
                    $this->assertSame('default', $params['QueueName']);
                    $this->assertSame('handle-to-delete', $params['ReceiptHandle']);
                    return true;
                })
            );

        $connector = new CmqQueue($this->client);
        $connector->setApp($this->app);
        $connector->deleteMessage('default', 'handle-to-delete');
        $this->addToAssertionCount(1);
    }

    public function testReleaseMessageDeletesAndResends()
    {
        // 1. DeleteCmqMsg 删除原消息
        $this->client->shouldReceive('callJson')->once()
            ->with(
                'DeleteCmqMsg',
                m::on(function (array $params): bool {
                    $this->assertSame('default', $params['QueueName']);
                    $this->assertSame('handle-to-release', $params['ReceiptHandle']);
                    return true;
                })
            );

        // 2. SendCmqMsg 投递新消息（payload 已更新 attempts，DelaySeconds 可选）
        $this->client->shouldReceive('callJson')->once()
            ->with(
                'SendCmqMsg',
                m::on(function (array $params): bool {
                    $this->assertSame('default', $params['QueueName']);
                    $this->assertSame('{"attempts":2}', $params['MsgContent']);
                    $this->assertSame(30, $params['DelaySeconds']);
                    return true;
                })
            );

        $connector = new CmqQueue($this->client);
        $connector->setApp($this->app);
        $connector->releaseMessage('default', 'handle-to-release', 30, '{"attempts":2}');
        $this->addToAssertionCount(1);
    }

    public function testReleaseMessageWithoutPayloadOnlyDeletes()
    {
        // 不传递 payload 时仅删除原消息，不再投递新消息
        $this->client->shouldReceive('callJson')->once()
            ->with('DeleteCmqMsg', m::any());
        $this->client->shouldReceive('callJson')->never()
            ->with('SendCmqMsg', m::any());

        $connector = new CmqQueue($this->client);
        $connector->setApp($this->app);
        $connector->releaseMessage('default', 'handle', 0, '');
        $this->addToAssertionCount(1);
    }

    public function testQueuePrefixIsApplied()
    {
        $this->client->shouldReceive('callJson')->once()
            ->with(
                'SendCmqMsg',
                m::on(function (array $params): bool {
                    $this->assertSame('my-app-default', $params['QueueName']);
                    return true;
                })
            )
            ->andReturn(['MsgId' => 'msg-prefixed']);

        $connector = new CmqQueue($this->client, 'my-app-');
        $connector->setApp($this->app);

        $connector->push('foo', []);
        $this->addToAssertionCount(1);
    }

    public function testMakeThrowsOnMissingConfig()
    {
        $this->expectException(\InvalidArgumentException::class);
        CmqQueue::__make([]);
    }

    public function testIsTransientErrorDetectsEmptyQueue()
    {
        $this->assertTrue(CmqQueue::isTransientError(
            new \RuntimeException('The queue is not found')
        ));
        $this->assertTrue(CmqQueue::isTransientError(
            new \RuntimeException('no message available')
        ));
        $this->assertFalse(CmqQueue::isTransientError(
            new \RuntimeException('InvalidParameterValue: something')
        ));
    }

    public function testSizeReadsActiveMsgNum()
    {
        $this->client->shouldReceive('callJson')->once()
            ->with(
                'DescribeCmqQueueDetail',
                m::on(function (array $params): bool {
                    $this->assertSame('default', $params['QueueName']);
                    return true;
                })
            )
            ->andReturn(['ActiveMsgNum' => 42]);

        $connector = new CmqQueue($this->client);
        $connector->setApp($this->app);

        $this->assertSame(42, $connector->size());
    }

    public function testSizeReturnsZeroOnTransientError()
    {
        $this->client->shouldReceive('callJson')->once()
            ->with('DescribeCmqQueueDetail', m::any())
            ->andThrow(new \RuntimeException('queue not found'));

        $connector = new CmqQueue($this->client);
        $connector->setApp($this->app);

        $this->assertSame(0, $connector->size());
    }

    public function testJobDeleteCallsDeleteMessage()
    {
        $connector = new CmqQueue($this->client);
        $connector->setApp($this->app);

        $this->client->shouldReceive('callJson')->once()
            ->with('DeleteCmqMsg', m::any());

        $job = new CmqJob($this->app, $connector, '{}', 'h', 'cmq', 'default');
        $job->delete();
        $this->assertTrue($job->isDeleted());
    }

    public function testJobReleaseIncrementsAttemptsAndResends()
    {
        $connector = new CmqQueue($this->client);
        $connector->setApp($this->app);

        // 第一次消费：payload 中无 attempts，attempts() = 0 + 1 = 1
        // release 时应写入 attempts: 1
        $this->client->shouldReceive('callJson')->once()
            ->with('DeleteCmqMsg', m::any());

        $this->client->shouldReceive('callJson')->once()
            ->with(
                'SendCmqMsg',
                m::on(function (array $params): bool {
                    $msg = json_decode($params['MsgContent'], true);
                    // attempts 从默认 0 累加：当前 attempts() = 1
                    $this->assertSame(1, $msg['attempts']);
                    $this->assertSame(15, $params['DelaySeconds']);
                    return true;
                })
            );

        $job = new CmqJob($this->app, $connector, '{}', 'h', 'cmq', 'default');
        $job->release(15);
        $this->assertTrue($job->isReleased());
    }

    public function testJobReleaseAccumulatesAttemptsAcrossRetries()
    {
        $connector = new CmqQueue($this->client);
        $connector->setApp($this->app);

        // 模拟第二次重试：payload 中已有 attempts: 2
        // attempts() = 2 + 1 = 3，release 时应写入 attempts: 3
        $this->client->shouldReceive('callJson')->once()
            ->with('DeleteCmqMsg', m::any());

        $this->client->shouldReceive('callJson')->once()
            ->with(
                'SendCmqMsg',
                m::on(function (array $params): bool {
                    $msg = json_decode($params['MsgContent'], true);
                    $this->assertSame(3, $msg['attempts']);
                    return true;
                })
            );

        $job = new CmqJob(
            $this->app,
            $connector,
            '{"attempts":2}',
            'h',
            'cmq',
            'default',
        );
        $job->release(5);
        $this->assertTrue($job->isReleased());
    }
}