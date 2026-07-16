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

use AliyunMNS\Client;
use AliyunMNS\Exception\MnsException;
use AliyunMNS\Requests\ReceiveMessageRequest;
use AliyunMNS\Requests\SendMessageRequest;
use AliyunMNS\Responses\ReceiveMessageResponse;
use DateTimeInterface;
use InvalidArgumentException;
use think\helper\Str;
use think\queue\Connector;
use think\queue\InteractsWithTime;
use think\queue\job\Mns as MnsJob;
use Throwable;
use Exception;
use RuntimeException;

/**
 * 阿里云轻量消息队列 MNS 队列模型驱动。
 *
 * 依赖：aliyun/aliyun-mns-php-sdk (>=1.0.0)
 * 参考文档：https://help.aliyun.com/zh/mns/developer-reference/queue-queue
 *
 * release 实现：先 deleteMessage 删除原消息，再 SendMessage 重新投递一条
 *（payload 中已写入最新的 attempts），与 Redis 驱动保持一致。
 *
 * MNS 原生支持 DelaySeconds 用于延迟投递，因此 later() 会直接使用原生能力。
 */
class Mns extends Connector
{
    use InteractsWithTime;

    /**
     * Access Key ID / Secret。
     */
    protected string $accessId;

    protected string $accessKey;

    /**
     * MNS 外网接入地址，形如 `https://1234567890123456.mns.cn-hangzhou.aliyuncs.com`。
     */
    protected string $endpoint;

    /**
     * 默认队列名（从配置读取）。
     */
    protected string $defaultQueue;

    /**
     * ReceiveMessage 等待时长（秒），用于长轮询。0 表示短轮询。
     */
    protected int $waitSeconds;

    /**
     * MNS 客户端实例（按需懒加载，便于单元测试注入 mock）。
     *
     * @var Client|null
     */
    protected ?Client $client = null;

    /**
     * 构造函数：便于单元测试注入。
     */
    public function __construct(
        string $accessId,
        string $accessKey,
        string $endpoint,
        string $defaultQueue = 'default',
        int    $waitSeconds = 0,
        ?Client $client = null,
    ) {
        if ($client === null && !class_exists(Client::class)) {
            throw new RuntimeException(
                'MNS SDK 未安装：请执行 composer require aliyun/aliyun-mns-php-sdk (>=1.0.0)。'
            );
        }

        $this->accessId     = $accessId;
        $this->accessKey    = $accessKey;
        $this->endpoint     = rtrim($endpoint, '/');
        $this->defaultQueue = $defaultQueue;
        $this->waitSeconds  = $waitSeconds;
        $this->client       = $client;
    }

    /**
     * 从配置数组创建连接器实例。
     *
     * 必需配置：access_id、access_key、endpoint。
     *
     * @param array<string, mixed> $config
     */
    public static function __make(array $config): self
    {
        if (!class_exists(Client::class)) {
            throw new RuntimeException(
                'MNS SDK 未安装：请执行 composer require aliyun/aliyun-mns-php-sdk'
            );
        }

        $accessId  = (string) ($config['access_id'] ?? '');
        $accessKey = (string) ($config['access_key'] ?? '');
        $endpoint  = (string) ($config['endpoint'] ?? '');

        if ($accessId === '' || $accessKey === '' || $endpoint === '') {
            throw new InvalidArgumentException(
                'MNS 连接配置不完整：必须提供 access_id, access_key 与 endpoint。'
            );
        }

        return new self(
            $accessId,
            $accessKey,
            $endpoint,
            (string) ($config['queue'] ?? 'default'),
            (int) ($config['wait_seconds'] ?? 0),
        );
    }

    /**
     * 解析队列名：若未指定则使用默认队列。
     */
    public function getQueueName(?string $queue): string
    {
        return $queue ?? $this->defaultQueue;
    }

    /**
     * 获取 MNS 客户端实例（按需初始化）。
     */
    public function getClient(): Client
    {
        if ($this->client === null) {
            $this->client = new Client($this->endpoint, $this->accessId, $this->accessKey);
        }

        return $this->client;
    }

    /**
     * 获取指定队列引用。
     *
     * @return mixed \AliyunMNS\Queue
     */
    public function getQueueRef(?string $queue = null)
    {
        $queueName = $this->getQueueName($queue);

        return $this->getClient()->getQueueRef($queueName, false);
    }

    /**
     * 查询队列中可见消息数（用于 size() 估算）。
     *
     * MNS SDK 通过 getQueueAttribute 的 ApproximateNumberOfMessages 字段做估算，
     * 若该字段不可用则返回 0。
     */
    public function size(?string $queue = null): int
    {
        $queueRef = $this->getQueueRef($queue);

        try {
            $attribute = $queueRef->getAttribute();
        } catch (Throwable $e) {
            if (self::isRecoverableMnsError($e)) {
                return 0;
            }

            throw $e;
        }

        $attributes = $attribute->getAttributes();

        if (!is_array($attributes)) {
            return 0;
        }

        $approximateNumberOfMessages = $attributes['ApproximateNumberOfMessages'] ?? null;

        if ($approximateNumberOfMessages === null || $approximateNumberOfMessages === '') {
            return 0;
        }

        return (int) $approximateNumberOfMessages;
    }

    public function pushRaw(string $payload, ?string $queue = null, array $options = []): mixed
    {
        $queueRef = $this->getQueueRef($queue);

        $delay = $options['delay'] ?? 0;

        if ($delay instanceof DateTimeInterface) {
            $delaySeconds = max(0, $delay->getTimestamp() - time());
        } else {
            $delaySeconds = max(0, (int) $delay);
        }

        $request = new SendMessageRequest($payload, $delaySeconds);

        try {
            $res = $queueRef->sendMessage($request);
        } catch (MnsException $e) {
            throw new RuntimeException(
                '[MNS SendMessage] ' . $e->getMessage(),
                (int) $e->getCode() ?: 500,
                $e
            );
        }

        return $res->getMessageId();
    }

    /**
     * 从 MNS 拉取一条消息。若队列为空返回 null。
     */
    public function pop(?string $queue = null): ?MnsJob
    {
        $queueRef = $this->getQueueRef($queue);

        $request = new ReceiveMessageRequest($this->waitSeconds);

        try {
            $res = $queueRef->receiveMessage($request);
        } catch (Throwable $e) {
            if (self::isRecoverableMnsError($e)) {
                return null;
            }

            if ($e instanceof MnsException) {
                throw new RuntimeException(
                    '[MNS ReceiveMessage] ' . $e->getMessage(),
                    (int) $e->getCode() ?: 500,
                    $e
                );
            }

            throw $e;
        }

        if (!$res instanceof ReceiveMessageResponse) {
            return null;
        }

        $messageBody = $res->getMessageBody();
        if (!is_string($messageBody) || $messageBody === '') {
            return null;
        }

        return new MnsJob(
            $this->app,
            $this,
            $messageBody,
            (string) $res->getReceiptHandle(),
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

        $queueRef = $this->getQueueRef($queue);

        try {
            $queueRef->deleteMessage($receiptHandle);
        } catch (MnsException $e) {
            if (self::isRecoverableMnsError($e)) {
                return;
            }

            throw new RuntimeException(
                '[MNS DeleteMessage] ' . $e->getMessage(),
                (int) $e->getCode() ?: 500,
                $e
            );
        }
    }

    /**
     * 重新投递消息：先 deleteMessage 删除原消息，再 SendMessage 重新投递
     *（payload 里已写入最新的 attempts），可带 DelaySeconds 实现延迟重试。
     */
    public function releaseMessage(
        string $queue,
        string $receiptHandle,
        int    $delay = 0,
        string $newPayload = '',
    ): void {
        if ($receiptHandle === '') {
            return;
        }

        $queueRef = $this->getQueueRef($queue);

        // 1. 删除原消息（忽略已不存在等可恢复错误）
        try {
            $queueRef->deleteMessage($receiptHandle);
        } catch (MnsException $e) {
            if (!self::isRecoverableMnsError($e)) {
                throw new RuntimeException(
                    '[MNS DeleteMessage] ' . $e->getMessage(),
                    (int) $e->getCode() ?: 500,
                    $e
                );
            }
        }

        // 2. 投递新消息（payload 里已写入最新的 attempts）
        if ($newPayload !== '') {
            $request = new SendMessageRequest($newPayload, max(0, $delay));

            try {
                $queueRef->sendMessage($request);
            } catch (MnsException $e) {
                throw new RuntimeException(
                    '[MNS SendMessage] ' . $e->getMessage(),
                    (int) $e->getCode() ?: 500,
                    $e
                );
            }
        }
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
            } catch (Exception $e) {
                // fallthrough
            }
        }

        return Str::random(32);
    }

    /**
     * 判断一个异常是否为可忽略的业务级错误（例如队列为空、没有消息、队列不存在、网络超时等）。
     *
     * 对于 ReceiveMessage 的长轮询场景，cURL 28（Operation timed out）等网络层错误应当
     * 视为"本次没拉到消息"，而不是致命错误，否则 worker 会因为偶发的网络抖动不停抛异常。
     */
    public static function isRecoverableMnsError(Throwable $e): bool
    {
        $className = strtolower($e::class);
        if (str_contains($className, 'messagenotexist') || str_contains($className, 'queuenotexist')) {
            return true;
        }

        $message = strtolower($e->getMessage());

        foreach (
            [
                'not found',
                'not exist',
                'no message',
                'message not exist',
                'queue not exist',
            ] as $keyword
        ) {
            if (str_contains($message, $keyword)) {
                return true;
            }
        }

        // cURL / Guzzle 网络层错误：长轮询超时、连接失败、SSL 握手失败、DNS 解析失败等。
        foreach (
            [
                'curl error 28',                // 操作超时（长轮询最常见）
                'operation timed out',
                '0 bytes received',
                'curl error 6',                 // DNS 解析失败
                'curl error 7',                 // 无法连接主机
                'curl error 35',                // SSL 握手失败
                'ssl connect error',
                'connection refused',
                'connection reset by peer',
                'network is unreachable',
                'resolving timed out',
                'name or service not known',
            ] as $keyword
        ) {
            if (str_contains($message, $keyword)) {
                return true;
            }
        }

        return false;
    }
}