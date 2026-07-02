<?php
// +----------------------------------------------------------------------
// | ThinkPHP [ WE CAN DO IT JUST THINK IT ]
// +----------------------------------------------------------------------
// | Copyright (c) 2006-2015 http://thinkphp.cn All rights reserved.
// +----------------------------------------------------------------------
// | Licensed under the Apache License, Version 2.0 )
// +----------------------------------------------------------------------
// | Author: watsonhaw <watsonhaw@hotmail.com>
// +----------------------------------------------------------------------

namespace think\queue\connector;

use DateTimeInterface;
use InvalidArgumentException;
use TencentCloud\Common\CommonClient;
use TencentCloud\Common\Credential;
use TencentCloud\Common\Profile\ClientProfile;
use TencentCloud\Common\Profile\HttpProfile;
use think\helper\Str;
use think\queue\Connector;
use think\queue\InteractsWithTime;
use think\queue\job\Cmq as CmqJob;

/**
 * 腾讯云 CMQ 消息队列驱动。
 *
 * 通过 `tencentcloud/common` (CommonClient) 以 JSON 方式调用 TDMQ 服务的 CMQ 兼容接口：
 *  - SendCmqMsg             -> 投递消息
 *  - ReceiveCmqMsg          -> 消费消息（包含 MsgBody/ReceiptHandle）
 *  - DeleteCmqMsg           -> 确认消费成功（删除已拿取的消息）
 *  - DescribeCmqQueueDetail -> 查询队列中可见消息数
 *
 * release 实现：由于 CMQ 不支持在不修改消息体的情况下更新 attempts，
 * 因此 release 会先 DeleteCmqMsg 删除原消息，再 SendCmqMsg 重新投递一条
 * （payload 包含最新的 attempts），与 Redis/Database 驱动保持一致。
 *
 * CMQ 本身支持 DelaySeconds 用于延迟投递，因此 later() 会直接使用
 * SDK 提供的原生能力，不需要应用层的 delayed/reserved 队列。
 */
class Cmq extends Connector
{
    use InteractsWithTime;

    protected CommonClient $client;

    /**
     * 队列前缀（用于区分同一账户下的多个应用队列）。
     */
    protected string $queuePrefix;

    /**
     * 默认队列名（从配置读取）。
     */
    protected string $defaultQueue;

    /**
     * ReceiveMessage 等待时长（秒），用于长轮询。0 表示短轮询。
     */
    protected int $pollingWaitSeconds;

    /**
     * 构造函数：允许直接注入 CommonClient，便于单元测试。
     */
    public function __construct(
        CommonClient $client,
        string $queuePrefix = '',
        string $defaultQueue = 'default',
        int $pollingWaitSeconds = 0,
    ) {
        $this->client              = $client;
        $this->queuePrefix         = $queuePrefix;
        $this->defaultQueue        = $defaultQueue;
        $this->pollingWaitSeconds = $pollingWaitSeconds;
    }

    /**
     * 从配置数组创建连接器实例。
     *
     * @param array<string, mixed> $config
     */
    public static function __make(array $config): self
    {
        if (!class_exists(CommonClient::class)) {
            throw new InvalidArgumentException(
                '请先安装腾讯云 SDK 依赖：composer require tencentcloud/common'
            );
        }

        $secretId = (string)($config['secret_id'] ?? '');
        $secretKey = (string)($config['secret_key'] ?? '');
        $region = (string)($config['region'] ?? '');

        if ($secretId === '' || $secretKey === '' || $region === '') {
            throw new InvalidArgumentException(
                'CMQ 连接配置不完整：必须提供 secret_id, secret_key 与 region。'
            );
        }

        $credential = new Credential($secretId, $secretKey);
        $profile = new ClientProfile();
        $httpProfile = new HttpProfile();
        $httpProfile->setEndpoint('tdmq.tencentcloudapi.com');
        $profile->setHttpProfile($httpProfile);

        $client = new CommonClient('tdmq', '2020-02-17', $credential, $region, $profile);

        return new self(
            $client,
            (string)($config['queue_prefix'] ?? ''),
            (string)($config['queue'] ?? 'default'),
            (int)($config['polling_wait_seconds'] ?? 0),
        );
    }

    /**
     * 队列名：可选前缀 + 业务名。
     */
    public function getQueueName(?string $queue): string
    {
        return $this->queuePrefix . ($queue ?? $this->defaultQueue);
    }

    /**
     * 查询队列中可见消息数，用于 size() 估算。
     */
    public function size(?string $queue = null): int
    {
        $queueName = $this->getQueueName($queue);

        $params = [
            'QueueName' => $queueName,
        ];

        try {
            $resp = $this->client->callJson('DescribeCmqQueueDetail', $params);
        } catch (\Throwable $e) {
            if (self::isTransientError($e)) {
                return 0;
            }
            throw $e;
        }

        if (!is_array($resp)) {
            return 0;
        }

        $activeMsgNum = $resp['ActiveMsgNum']
            ?? ($resp['QueueDescribe']['ActiveMsgNum'] ?? null)
            ?? ($resp['QueueSet'][0]['ActiveMsgNum'] ?? null);

        if ($activeMsgNum === null) {
            return 0;
        }

        return (int)$activeMsgNum;
    }

    public function push(object|string $job, mixed $data = '', ?string $queue = null): mixed
    {
        return $this->pushRaw($this->createPayload($job, $data), $queue);
    }

    public function pushRaw(string $payload, ?string $queue = null, array $options = []): mixed
    {
        $queueName = $this->getQueueName($queue);

        $params = [
            'QueueName' => $queueName,
            'MsgContent' => $payload,
            'DelaySeconds' => max(0, (int)($options['DelaySeconds'] ?? 0)),
        ];

        $resp = $this->client->callJson('SendCmqMsg', $params);

        if (!is_array($resp)) {
            return null;
        }

        return $resp['MsgId'] ?? null;
    }

    public function later(DateTimeInterface|int $delay, object|string $job, mixed $data = '', ?string $queue = null): mixed
    {
        return $this->pushRaw($this->createPayload($job, $data), $queue, [
            'DelaySeconds' => max(0, $this->availableAt($delay) - time()),
        ]);
    }

    /**
     * 从 CMQ 拉取一条消息。若队列为空返回 null。
     */
    public function pop(?string $queue = null): ?CmqJob
    {
        $queueName = $this->getQueueName($queue);

        $params = [
            'QueueName' => $queueName,
            'PollingWaitSeconds' => $this->pollingWaitSeconds,
        ];

        try {
            $resp = $this->client->callJson('ReceiveCmqMsg', $params);
        } catch (\Throwable $e) {
            if (self::isTransientError($e)) {
                return null;
            }
            throw $e;
        }

        if (!is_array($resp)) {
            return null;
        }

        $msg = $resp['MsgBody'] ?? ($resp['MsgContent'] ?? null);
        if (!is_string($msg)) {
            return null;
        }

        return new CmqJob(
            $this->app,
            $this,
            $msg,
            (string)($resp['ReceiptHandle'] ?? ''),
            $this->connection,
            $queue ?? $this->defaultQueue,
        );
    }

    /**
     * 根据 ReceiptHandle 删除已消费成功的消息。
     */
    public function deleteMessage(string $queue, string $receiptHandle): void
    {
        if ($receiptHandle === '') {
            return;
        }

        $params = [
            'QueueName' => $this->getQueueName($queue),
            'ReceiptHandle' => $receiptHandle,
        ];

        $this->client->callJson('DeleteCmqMsg', $params);
    }

    /**
     * 重新投递消息。为了让 `attempts` 能被累计（从而使 maxTries
     * 机制正常工作），不使用 ModifyMessageVisibility（它不改消息体），
     * 而是：
     *   1. DeleteCmqMsg — 删除原消息
     *   2. SendCmqMsg   — 投递新消息（payload 已写入最新的 attempts）
     *                    可带 DelaySeconds 实现延迟重试。
     */
    public function releaseMessage(
        string $queue,
        string $receiptHandle,
        int    $delay = 0,
        string $newPayload = '',
    ): void
    {
        if ($receiptHandle === '') {
            return;
        }

        $queueName = $this->getQueueName($queue);

        // 1. 删除原消息
        $deleteParams = [
            'QueueName' => $queueName,
            'ReceiptHandle' => $receiptHandle,
        ];
        $this->client->callJson('DeleteCmqMsg', $deleteParams);

        // 2. 投递新消息（payload 里已写入最新的 attempts）
        if ($newPayload !== '') {
            $sendParams = [
                'QueueName' => $queueName,
                'MsgContent' => $newPayload,
                'DelaySeconds' => max(0, $delay),
            ];

            $this->client->callJson('SendCmqMsg', $sendParams);
        }
    }

    /**
     * @return array<string, mixed>
     */
    protected function createPayloadArray(object|string $job, mixed $data = ''): array
    {
        return array_merge(parent::createPayloadArray($job, $data), [
            'id' => $this->getRandomId(),
            'attempts' => 0,
        ]);
    }

    protected function getRandomId(): string
    {
        if (function_exists('random_bytes')) {
            try {
                return bin2hex(random_bytes(16));
            } catch (\Exception $e) {
                // fallthrough
            }
        }

        return Str::random(32);
    }

    /**
     * 判断一个异常是否为可忽略的瞬时错误（例如队列为空、不存在等）。
     */
    public static function isTransientError(\Throwable $e): bool
    {
        $message = strtolower($e->getMessage());

        foreach (['notfound', 'not found', 'no message', 'notexist', 'empty'] as $keyword) {
            if (str_contains($message, $keyword)) {
                return true;
            }
        }

        $code = strtolower((string)$e->getCode());
        foreach (['notfound', 'notexist', 'empty'] as $keyword) {
            if (str_contains($code, $keyword)) {
                return true;
            }
        }

        return false;
    }
}