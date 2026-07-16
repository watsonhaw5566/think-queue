<?php

namespace think\test\queue;

use AliyunMNS\Client;
use AliyunMNS\Exception\MnsException;
use AliyunMNS\Requests\SendMessageRequest;
use AliyunMNS\Requests\ReceiveMessageRequest;
use AliyunMNS\Responses\ReceiveMessageResponse;
use AliyunMNS\Responses\GetQueueAttributeResponse;
use Mockery as m;
use think\queue\connector\Mns as MnsQueue;
use think\queue\job\Mns as MnsJob;
use InvalidArgumentException;
use RuntimeException;

class MnsConnectorTest extends TestCase
{
    /**
     * 创建一个带 mock Client 的 Mns 连接器：
     * - Client 通过构造函数注入（跳过 class_exists 检查）
     * - Client->getQueueRef() 返回一个 mock queue
     */
    private function makeConnectorWithMockClient(): MnsQueue
    {
        $mockQueue  = m::mock();
        $mockClient = m::mock(Client::class);
        $mockClient->shouldReceive('getQueueRef')->andReturn($mockQueue);

        $connector = new MnsQueue(
            'test-access-id',
            'test-access-key',
            'https://test.mns.example.com',
            'default',
            0,
            $mockClient,
        );
        $connector->setApp($this->app);

        return $connector;
    }

    /**
     * 从 connector 中取出 mock queue（用于设置期望值）。
     *
     * @return m\MockInterface
     */
    private function getMockQueue(MnsQueue $connector)
    {
        return $connector->getClient()->getQueueRef('default');
    }

    public function testPushProperlySendsMessage()
    {
        $connector = $this->makeConnectorWithMockClient();
        $queue     = $this->getMockQueue($connector);

        $mockResponse = m::mock();
        $mockResponse->shouldReceive('getMessageId')->andReturn('msg-abc123');

        $queue->shouldReceive('sendMessage')->once()
            ->with(m::type(SendMessageRequest::class))
            ->andReturn($mockResponse);

        $result = $connector->push('foo', ['data' => 'bar']);
        $this->assertInstanceOf(\think\queue\PendingDispatch::class, $result);
        $this->assertSame('msg-abc123', $result->dispatch());
    }

    public function testLaterUsesDelaySeconds()
    {
        $connector = $this->makeConnectorWithMockClient();
        $queue     = $this->getMockQueue($connector);

        $mockResponse = m::mock();
        $mockResponse->shouldReceive('getMessageId')->andReturn('msg-later');

        $queue->shouldReceive('sendMessage')->once()
            ->with(m::on(function (SendMessageRequest $request): bool {
                $this->assertSame(60, $request->getDelaySeconds());

                return true;
            }))
            ->andReturn($mockResponse);

        $connector->push('foo', [])->delay(60);
        $this->addToAssertionCount(1);
    }

    public function testPopReturnsMnsJobWhenMessageAvailable()
    {
        $payload = json_encode(['job' => 'foo', 'data' => ['data' => 'bar']]);

        $connector = $this->makeConnectorWithMockClient();
        $queue     = $this->getMockQueue($connector);

        $mockResponse = m::mock(ReceiveMessageResponse::class);
        $mockResponse->shouldReceive('getMessageBody')->andReturn($payload);
        $mockResponse->shouldReceive('getReceiptHandle')->andReturn('handle-xyz');

        $queue->shouldReceive('receiveMessage')->once()
            ->with(m::type(ReceiveMessageRequest::class))
            ->andReturn($mockResponse);

        $job = $connector->pop();

        $this->assertInstanceOf(MnsJob::class, $job);
        $this->assertSame($payload, $job->getRawBody());
        $this->assertSame('handle-xyz', $job->getReceiptHandle());
    }

    public function testPopReturnsNullWhenEmpty()
    {
        $connector = $this->makeConnectorWithMockClient();
        $queue     = $this->getMockQueue($connector);

        // 用真实的 MnsException：getMessage() / getCode() 是 final 方法无法 mock
        $queue->shouldReceive('receiveMessage')->once()
            ->with(m::type(ReceiveMessageRequest::class))
            ->andThrow(new MnsException(404, 'The message you want to receive is not exist'));

        $this->assertNull($connector->pop());
    }

    public function testPopReturnsNullOnCurlTimeout()
    {
        $connector = $this->makeConnectorWithMockClient();
        $queue     = $this->getMockQueue($connector);

        // MNS SDK 在长轮询超时或网络抖动时会抛出 MnsException，消息中包含
        // "cURL error 28: Operation timed out ... with 0 bytes received"。
        // 这种情况应视为"没拉到消息"，worker 可继续下一次循环。
        $queue->shouldReceive('receiveMessage')->once()
            ->with(m::type(ReceiveMessageRequest::class))
            ->andThrow(new MnsException(0, 'cURL error 28: Operation timed out after 35002 milliseconds with 0 bytes received'));

        $this->assertNull($connector->pop());
    }

    public function testPopReturnsNullOnConnectionFailure()
    {
        $connector = $this->makeConnectorWithMockClient();
        $queue     = $this->getMockQueue($connector);

        $queue->shouldReceive('receiveMessage')->once()
            ->with(m::type(ReceiveMessageRequest::class))
            ->andThrow(new MnsException(0, 'cURL error 7: Failed to connect to example.com port 443: Connection refused'));

        $this->assertNull($connector->pop());
    }

    public function testPopThrowsOnFatalMnsError()
    {
        $connector = $this->makeConnectorWithMockClient();
        $queue     = $this->getMockQueue($connector);

        $queue->shouldReceive('receiveMessage')->once()
            ->with(m::type(ReceiveMessageRequest::class))
            ->andThrow(new MnsException(500, 'InternalServerError'));

        $this->expectException(RuntimeException::class);
        $connector->pop();
    }

    public function testDeleteMessageUsesReceiptHandle()
    {
        $connector = $this->makeConnectorWithMockClient();
        $queue     = $this->getMockQueue($connector);

        $queue->shouldReceive('deleteMessage')->once()->with('handle-to-delete');

        $connector->deleteMessage('default', 'handle-to-delete');
        $this->addToAssertionCount(1);
    }

    public function testReleaseMessageDeletesAndResends()
    {
        $connector = $this->makeConnectorWithMockClient();
        $queue     = $this->getMockQueue($connector);

        $queue->shouldReceive('deleteMessage')->once()->with('handle-to-release');

        $mockResponse = m::mock();
        $mockResponse->shouldReceive('getMessageId')->andReturn('msg-new');

        $queue->shouldReceive('sendMessage')->once()
            ->with(m::on(function (SendMessageRequest $request): bool {
                $this->assertSame(30, $request->getDelaySeconds());
                $this->assertSame('{"attempts":2}', $request->getMessageBody());

                return true;
            }))
            ->andReturn($mockResponse);

        $connector->releaseMessage('default', 'handle-to-release', 30, '{"attempts":2}');
        $this->addToAssertionCount(1);
    }

    public function testReleaseMessageWithoutPayloadOnlyDeletes()
    {
        $connector = $this->makeConnectorWithMockClient();
        $queue     = $this->getMockQueue($connector);

        $queue->shouldReceive('deleteMessage')->once()->with('handle');
        $queue->shouldReceive('sendMessage')->never();

        $connector->releaseMessage('default', 'handle', 0, '');
        $this->addToAssertionCount(1);
    }

    public function testMakeThrowsOnMissingConfig()
    {
        $this->expectException(InvalidArgumentException::class);
        MnsQueue::__make([]);
    }

    public function testSizeReadsApproximateNumberOfMessages()
    {
        $connector = $this->makeConnectorWithMockClient();
        $queue     = $this->getMockQueue($connector);

        $mockAttrResponse = m::mock(GetQueueAttributeResponse::class);
        $mockAttrResponse->shouldReceive('getAttributes')
            ->andReturn(['ApproximateNumberOfMessages' => 42]);

        $queue->shouldReceive('getAttribute')->once()->andReturn($mockAttrResponse);

        $this->assertSame(42, $connector->size());
    }

    public function testSizeReturnsZeroWhenAttributeUnavailable()
    {
        $connector = $this->makeConnectorWithMockClient();
        $queue     = $this->getMockQueue($connector);

        $mockAttrResponse = m::mock(GetQueueAttributeResponse::class);
        $mockAttrResponse->shouldReceive('getAttributes')->andReturn([]);

        $queue->shouldReceive('getAttribute')->once()->andReturn($mockAttrResponse);

        $this->assertSame(0, $connector->size());
    }

    public function testSizeReturnsZeroOnRecoverableMnsError()
    {
        $connector = $this->makeConnectorWithMockClient();
        $queue     = $this->getMockQueue($connector);

        $queue->shouldReceive('getAttribute')->once()
            ->andThrow(new MnsException(404, 'The queue you want to get is not exist'));

        $this->assertSame(0, $connector->size());
    }

    public function testJobDeleteCallsDeleteMessage()
    {
        $connector = $this->makeConnectorWithMockClient();
        $queue     = $this->getMockQueue($connector);

        $queue->shouldReceive('deleteMessage')->once()->with('job-handle');

        $job = new MnsJob($this->app, $connector, '{}', 'job-handle', 'mns', 'default');
        $job->delete();
        $this->assertTrue($job->isDeleted());
    }

    public function testJobReleaseIncrementsAttemptsAndResends()
    {
        $connector = $this->makeConnectorWithMockClient();
        $queue     = $this->getMockQueue($connector);

        $queue->shouldReceive('deleteMessage')->once()->with('release-handle');

        $mockResponse = m::mock();
        $mockResponse->shouldReceive('getMessageId')->andReturn('msg-retry');

        $queue->shouldReceive('sendMessage')->once()
            ->with(m::on(function (SendMessageRequest $request): bool {
                $body = json_decode($request->getMessageBody(), true);
                $this->assertSame(1, (int) ($body['attempts'] ?? -1));
                $this->assertSame(15, $request->getDelaySeconds());

                return true;
            }))
            ->andReturn($mockResponse);

        $job = new MnsJob($this->app, $connector, '{}', 'release-handle', 'mns', 'default');
        $job->release(15);
        $this->assertTrue($job->isReleased());
    }

    public function testJobReleaseAccumulatesAttemptsAcrossRetries()
    {
        $connector = $this->makeConnectorWithMockClient();
        $queue     = $this->getMockQueue($connector);

        $queue->shouldReceive('deleteMessage')->once()->with('retry-handle');

        $mockResponse = m::mock();
        $mockResponse->shouldReceive('getMessageId')->andReturn('msg-retry2');

        $queue->shouldReceive('sendMessage')->once()
            ->with(m::on(function (SendMessageRequest $request): bool {
                $body = json_decode($request->getMessageBody(), true);
                $this->assertSame(3, (int) ($body['attempts'] ?? -1));

                return true;
            }))
            ->andReturn($mockResponse);

        $job = new MnsJob(
            $this->app,
            $connector,
            '{"attempts":2}',
            'retry-handle',
            'mns',
            'default',
        );
        $job->release(5);
        $this->assertTrue($job->isReleased());
    }
}