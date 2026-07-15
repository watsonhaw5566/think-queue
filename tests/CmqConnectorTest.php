<?php

namespace think\test\queue;

use Mockery as m;
use think\queue\connector\Cmq as CmqQueue;
use think\queue\job\Cmq as CmqJob;
use InvalidArgumentException;

class CmqConnectorTest extends TestCase
{
    /**
     * 创建一个 Cmq 连接器：部分 mock doHttpPost 方法，使它返回预设 JSON 而不发真实 HTTP 请求。
     *
     * @return CmqQueue&m\MockInterface
     */
    private function makeConnectorWithHttpMock()
    {
        $connector = m::mock(
            CmqQueue::class . '[doHttpPost]',
            ['AK-test', 'test-secret-key', 'ap-guangzhou', 'https://cmq-gz.example.com', 'default', 0]
        );
        $connector->shouldAllowMockingProtectedMethods();

        return $connector;
    }

    /**
     * 创建一个 Cmq 连接器，同时 mock doHttpPost 与 doHttpPostWithHeaders（用于 size()）。
     *
     * @return CmqQueue&m\MockInterface
     */
    private function makeConnectorWithAllHttpMock()
    {
        $connector = m::mock(
            CmqQueue::class . '[doHttpPost,doHttpPostWithHeaders]',
            ['AK-test', 'test-secret-key', 'ap-guangzhou', 'https://cmq-gz.example.com', 'default', 0]
        );
        $connector->shouldAllowMockingProtectedMethods();

        return $connector;
    }

    public function testPushProperlySendsMessageToCmq()
    {
        $connector = $this->makeConnectorWithHttpMock();
        $connector->shouldReceive('doHttpPost')->once()
            ->with(
                m::type('string'),
                m::on(function (array $params): bool {
                    $this->assertSame('SendMessage', $params['Action'] ?? null);
                    $this->assertSame('default', $params['queueName'] ?? null);
                    $this->assertNotEmpty($params['msgBody'] ?? null);
                    $this->assertSame(0, (int)($params['delaySeconds'] ?? 0));
                    $this->assertNotEmpty($params['Signature'] ?? null);
                    $this->assertNotEmpty($params['SignatureMethod'] ?? null);
                    $this->assertNotEmpty($params['Timestamp'] ?? null);
                    $this->assertNotEmpty($params['Nonce'] ?? null);

                    return true;
                })
            )
            ->andReturn(json_encode(['code' => 0, 'msgId' => 'msg-12345']));

        $connector->setApp($this->app);

        // push() 返回 PendingDispatch，真实投递在析构或调用 ->delay()/->dispatch() 时发生
        $result = $connector->push('foo', ['data' => 'bar']);
        $this->assertInstanceOf(\think\queue\PendingDispatch::class, $result);
        $this->assertSame('msg-12345', $result->dispatch());
    }

    public function testLaterUsesDelaySeconds()
    {
        $connector = $this->makeConnectorWithHttpMock();
        $connector->shouldReceive('doHttpPost')->once()
            ->with(
                m::type('string'),
                m::on(function (array $params): bool {
                    $this->assertSame('SendMessage', $params['Action'] ?? null);
                    $this->assertSame(60, (int)($params['delaySeconds'] ?? null));

                    return true;
                })
            )
            ->andReturn(json_encode(['code' => 0, 'msgId' => 'msg-later']));

        $connector->setApp($this->app);

        $connector->push('foo', [])->delay(60);
        $this->addToAssertionCount(1);
    }

    public function testPopReturnsCmqJobWhenMessageAvailable()
    {
        $payload = json_encode(['job' => 'foo', 'data' => ['data' => 'bar']]);

        $connector = $this->makeConnectorWithHttpMock();
        $connector->shouldReceive('doHttpPost')->once()
            ->with(
                m::type('string'),
                m::on(function (array $params): bool {
                    $this->assertSame('ReceiveMessage', $params['Action'] ?? null);
                    $this->assertSame('default', $params['queueName'] ?? null);

                    return true;
                })
            )
            ->andReturn(json_encode([
                'code'          => 0,
                'msgBody'       => $payload,
                'receiptHandle' => 'handle-abc',
            ]));

        $connector->setApp($this->app);

        $job = $connector->pop();

        $this->assertInstanceOf(CmqJob::class, $job);
        $this->assertSame($payload, $job->getRawBody());
        $this->assertSame('handle-abc', $job->getReceiptHandle());
    }

    public function testPopReturnsNullWhenEmpty()
    {
        $connector = $this->makeConnectorWithHttpMock();
        $connector->shouldReceive('doHttpPost')->once()
            ->with(m::type('string'), m::hasKey('Action'))
            ->andReturn(json_encode(['code' => 0, 'msgBody' => null, 'receiptHandle' => null]));

        $connector->setApp($this->app);

        $this->assertNull($connector->pop());
    }

    public function testDeleteMessageUsesReceiptHandle()
    {
        $connector = $this->makeConnectorWithHttpMock();
        $connector->shouldReceive('doHttpPost')->once()
            ->with(
                m::type('string'),
                m::on(function (array $params): bool {
                    $this->assertSame('DeleteMessage', $params['Action'] ?? null);
                    $this->assertSame('default', $params['queueName'] ?? null);
                    $this->assertSame('handle-to-delete', $params['receiptHandle'] ?? null);

                    return true;
                })
            )
            ->andReturn(json_encode(['code' => 0]));

        $connector->setApp($this->app);
        $connector->deleteMessage('default', 'handle-to-delete');
        $this->addToAssertionCount(1);
    }

    public function testReleaseMessageDeletesAndResends()
    {
        $connector = $this->makeConnectorWithHttpMock();

        // 1. DeleteMessage 删除原消息
        $connector->shouldReceive('doHttpPost')->once()
            ->with(
                m::type('string'),
                m::on(function (array $params): bool {
                    $this->assertSame('DeleteMessage', $params['Action'] ?? null);
                    $this->assertSame('default', $params['queueName'] ?? null);
                    $this->assertSame('handle-to-release', $params['receiptHandle'] ?? null);

                    return true;
                })
            )
            ->andReturn(json_encode(['code' => 0]));

        // 2. SendMessage 投递新消息（payload 已写入 attempts，delaySeconds 可选）
        $connector->shouldReceive('doHttpPost')->once()
            ->with(
                m::type('string'),
                m::on(function (array $params): bool {
                    $this->assertSame('SendMessage', $params['Action'] ?? null);
                    $this->assertSame('default', $params['queueName'] ?? null);
                    $this->assertSame('{"attempts":2}', $params['msgBody'] ?? null);
                    $this->assertSame(30, (int)($params['delaySeconds'] ?? null));

                    return true;
                })
            )
            ->andReturn(json_encode(['code' => 0, 'msgId' => 'msg-new']));

        $connector->setApp($this->app);
        $connector->releaseMessage('default', 'handle-to-release', 30, '{"attempts":2}');
        $this->addToAssertionCount(1);
    }

    public function testReleaseMessageWithoutPayloadOnlyDeletes()
    {
        $connector = $this->makeConnectorWithHttpMock();

        // 不传递 payload 时仅 DeleteMessage 一次，不 SendMessage
        $connector->shouldReceive('doHttpPost')->once()
            ->with(
                m::type('string'),
                m::on(function (array $params): bool {
                    return ($params['Action'] ?? null) === 'DeleteMessage';
                })
            )
            ->andReturn(json_encode(['code' => 0]));

        $connector->setApp($this->app);
        $connector->releaseMessage('default', 'handle', 0, '');
        $this->addToAssertionCount(1);
    }

    public function testMakeThrowsOnMissingConfig()
    {
        $this->expectException(InvalidArgumentException::class);
        CmqQueue::__make([]);
    }

    public function testSizeReadsActiveMsgNum()
    {
        $connector = $this->makeConnectorWithAllHttpMock();
        $connector->shouldReceive('doHttpPostWithHeaders')->once()
            ->with(
                m::type('string'),
                m::on(function (string $body): bool {
                    $data = json_decode($body, true);
                    $this->assertSame('default', $data['QueueName'] ?? null);

                    return true;
                }),
                m::type('array'),
            )
            ->andReturn(json_encode(['Response' => ['ActiveMsgNum' => 42]]));

        $connector->setApp($this->app);

        $this->assertSame(42, $connector->size());
    }

    public function testJobDeleteCallsDeleteMessage()
    {
        $connector = $this->makeConnectorWithHttpMock();
        $connector->shouldReceive('doHttpPost')->once()
            ->andReturn(json_encode(['code' => 0]));
        $connector->setApp($this->app);

        $job = new CmqJob($this->app, $connector, '{}', 'h', 'cmq', 'default');
        $job->delete();
        $this->assertTrue($job->isDeleted());
    }

    public function testJobReleaseIncrementsAttemptsAndResends()
    {
        $connector = $this->makeConnectorWithHttpMock();
        $connector->setApp($this->app);

        // 两次 doHttpPost：第一次 DeleteMessage，第二次 SendMessage（attempts 从 0 累加为 1）
        $connector->shouldReceive('doHttpPost')->ordered()
            ->andReturn(json_encode(['code' => 0]));
        $connector->shouldReceive('doHttpPost')->ordered()
            ->with(
                m::type('string'),
                m::on(function (array $params): bool {
                    $msg = json_decode((string)($params['msgBody'] ?? '{}'), true);
                    $this->assertSame(1, (int)($msg['attempts'] ?? -1));
                    $this->assertSame(15, (int)($params['delaySeconds'] ?? null));

                    return true;
                })
            )
            ->andReturn(json_encode(['code' => 0, 'msgId' => 'x']));

        $job = new CmqJob($this->app, $connector, '{}', 'h', 'cmq', 'default');
        $job->release(15);
        $this->assertTrue($job->isReleased());
    }

    public function testJobReleaseAccumulatesAttemptsAcrossRetries()
    {
        $connector = $this->makeConnectorWithHttpMock();
        $connector->setApp($this->app);

        // payload 中已有 attempts: 2 → release 时应写入 attempts: 3
        $connector->shouldReceive('doHttpPost')->ordered()
            ->andReturn(json_encode(['code' => 0]));
        $connector->shouldReceive('doHttpPost')->ordered()
            ->with(
                m::type('string'),
                m::on(function (array $params): bool {
                    $msg = json_decode((string)($params['msgBody'] ?? '{}'), true);
                    $this->assertSame(3, (int)($msg['attempts'] ?? -1));

                    return true;
                })
            )
            ->andReturn(json_encode(['code' => 0, 'msgId' => 'x']));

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
