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
use Random\RandomException;
use TencentCloud\Common\CommonClient;
use TencentCloud\Common\Credential;
use TencentCloud\Common\Profile\ClientProfile;
use TencentCloud\Common\Profile\HttpProfile;
use think\helper\Str;
use think\queue\Connector;
use think\queue\InteractsWithTime;
use think\queue\job\Cmq as CmqJob;
use Throwable;

/**
 * 腾讯云 CMQ 消息队列驱动（混合调用模式）。
 *
 *   - size()                     -> tencentcloud/common (CommonClient::callJson)
 *                                   通过 DescribeCmqQueueDetail 查询队列中可见消息数。
 *
 *   - push / pop / delete / release -> CMQ 原生 HTTP 接口（`curl` + HMAC-SHA1 签名）
 *                                   使用 SendMessage / ReceiveMessage / DeleteMessage。
 *                                   这组接口由控制台分配的 `endpoint` 入口提供，
 *                                   签名方式与云 API 不同（使用纯 HTTP form 请求）。
 *
 * 因此构造时需要同时传入：
 *   - CommonClient            -> 供 size() 使用（依赖 region 与 tdmq.tencentcloudapi.com）
 *   - secretId / secretKey    -> 用于 CMQ 原生接口签名
 *   - endpoint                -> CMQ 原生接口入口地址（如 https://cmq-gz.publicXXX.tencenttdmq.com）
 *
 * release 实现：先 DeleteMessage 删除原消息，再 SendMessage 重新投递一条
 *（payload 包含最新的 attempts），与 Redis/Database 驱动保持一致。
 *
 * CMQ 本身支持 delaySeconds 用于延迟投递，因此 later() 会直接使用原生能力。
 */
class Cmq extends Connector
{
    use InteractsWithTime;

    /**
     * 保留 CommonClient：size() 通过 DescribeCmqQueueDetail 查询队列详情。
     */
    protected CommonClient $client;

    /**
     * CMQ 原生接口签名所需。
     */
    protected string $secretId;

    protected string $secretKey;

    /**
     * CMQ 原生接口入口地址（从控制台复制）。
     * 例如：https://cmq-gz.publicXXX.tencenttdmq.com
     */
    protected string $endpoint;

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
        string       $secretId,
        string       $secretKey,
        string       $endpoint,
        string       $defaultQueue = 'default',
        int          $pollingWaitSeconds = 0,
    )
    {
        $this->client = $client;
        $this->secretId = $secretId;
        $this->secretKey = $secretKey;
        $this->endpoint = rtrim($endpoint, '/');
        $this->defaultQueue = $defaultQueue;
        $this->pollingWaitSeconds = $pollingWaitSeconds;
    }

    /**
     * 从配置数组创建连接器实例。
     *
     * 必需配置：secret_id、secret_key、region（供 DescribeCmqQueueDetail 使用）
     * 以及 endpoint（供 CMQ 原生接口使用）。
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
        $endpoint = (string)($config['endpoint'] ?? '');

        if ($secretId === '' || $secretKey === '' || $region === '' || $endpoint === '') {
            throw new InvalidArgumentException(
                'CMQ 连接配置不完整：必须提供 secret_id, secret_key, region 与 endpoint。'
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
            $secretId,
            $secretKey,
            $endpoint,
            (string)($config['queue'] ?? 'default'),
            (int)($config['polling_wait_seconds'] ?? 0),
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
            if (self::isRecoverableCmqError($e)) {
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
            'queueName' => $queueName,
            'msgBody' => $payload,
            'delaySeconds' => max(0, (int)($options['delaySeconds'] ?? 0)),
        ];

        $resp = $this->callCmqApi('SendMessage', $params);

        return $resp['msgId'] ?? null;
    }

    public function later(DateTimeInterface|int $delay, object|string $job, mixed $data = '', ?string $queue = null): mixed
    {
        return $this->pushRaw($this->createPayload($job, $data), $queue, [
            'delaySeconds' => $delay,
        ]);
    }

    /**
     * 从 CMQ 拉取一条消息。若队列为空返回 null。
     *
     * CMQ 在队列为空时 ReceiveMessage 会返回 code=10200 ("no message")，
     * 这属于正常的空队列情况，将其静默为 null，避免 worker 循环被异常中断。
     */
    public function pop(?string $queue = null): ?CmqJob
    {
        $queueName = $this->getQueueName($queue);

        $params = [
            'queueName' => $queueName,
            'pollingWaitSeconds' => $this->pollingWaitSeconds,
        ];

        try {
            $resp = $this->callCmqApi('ReceiveMessage', $params);
        } catch (Throwable $e) {
            if (self::isRecoverableCmqError($e)) {
                return null;
            }

            throw $e;
        }

        $msg = $resp['msgBody'] ?? null;
        if (!is_string($msg)) {
            return null;
        }

        return new CmqJob(
            $this->app,
            $this,
            $msg,
            (string)($resp['receiptHandle'] ?? ''),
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
            'queueName' => $this->getQueueName($queue),
            'receiptHandle' => $receiptHandle,
        ];

        $this->callCmqApi('DeleteMessage', $params);
    }

    /**
     * 重新投递消息。为了让 `attempts` 能被累计（从而使 maxTries
     * 机制正常工作），不使用 ModifyMessageVisibility（它不改消息体），
     * 而是：
     *   1. DeleteMessage — 删除原消息
     *   2. SendMessage   — 投递新消息（payload 已写入最新的 attempts）
     *                    可带 delaySeconds 实现延迟重试。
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
            'queueName' => $queueName,
            'receiptHandle' => $receiptHandle,
        ];
        $this->callCmqApi('DeleteMessage', $deleteParams);

        // 2. 投递新消息（payload 里已写入最新的 attempts）
        if ($newPayload !== '') {
            $sendParams = [
                'queueName' => $queueName,
                'msgBody' => $newPayload,
                'delaySeconds' => max(0, $delay),
            ];

            $this->callCmqApi('SendMessage', $sendParams);
        }
    }

    /**
     * 调用 CMQ 原生 HTTP 接口（带 HMAC-SHA1 签名）。
     *
     * CMQ 原生接口的签名与云 API 不同：
     *   - 所有请求参数（包括 Action）按键名字典序排序
     *   - 构造签名原文：POST + 主机名 + "/v2/index.php?" + urlencoded(key=value&key=value...)
     *   - 使用 secretKey 做 HMAC-SHA1，结果再 Base64 编码
     *   - 最终请求以 form-urlencoded POST 发送，参数必须包含 Signature
     *
     * @param string $action 接口名，如 SendMessage / ReceiveMessage / DeleteMessage
     * @param array<string, mixed> $params 业务参数（不含签名相关）
     * @return array<string, mixed>       接口返回的 JSON 解析结果
     * @throws \RuntimeException|RandomException          当 HTTP 失败或接口返回 code != 0
     */
    private function callCmqApi(string $action, array $params): array
    {
        $params['Action'] = $action;
        $params['SecretId'] = $this->secretId;
        $params['Timestamp'] = time();
        $params['Nonce'] = random_int(100000, 9999999);
        $params['SignatureMethod'] = 'HmacSHA1';

        ksort($params, SORT_STRING);

        $host = (string)parse_url($this->endpoint, PHP_URL_HOST);

        $signString = 'POST' . $host . '/v2/index.php?' . http_build_query($params, '', '&', PHP_QUERY_RFC3986);
        $signature = base64_encode(hash_hmac('sha1', $signString, $this->secretKey, true));
        $params['Signature'] = $signature;

        $body = $this->doHttpPost($this->endpoint . '/v2/index.php', $params);
        $data = json_decode($body, true);

        if (!is_array($data)) {
            throw new \RuntimeException('CMQ 接口返回数据格式异常: ' . substr($body, 0, 200), 500);
        }

        $code = (int)($data['code'] ?? 0);
        if ($code !== 0) {
            throw new \RuntimeException(
                sprintf(
                    '[CMQ %s] %s (code=%d)',
                    $action,
                    $data['message'] ?? ($data['Message'] ?? '未知错误'),
                    $code
                ),
                $code
            );
        }

        return $data;
    }

    /**
     * 执行一次 HTTP POST 请求。
     *
     * 独立为一个方法是为了方便在单元测试中部分 mock（返回预置数据，而不发真实网络请求）。
     *
     * @param string $url 完整 URL（含 scheme / host / path）
     * @param array<string, mixed> $params form 参数
     */
    protected function doHttpPost(string $url, array $params): string
    {
        $ch = curl_init($url);
        try {
            curl_setopt_array($ch, [
                CURLOPT_POST => true,
                CURLOPT_POSTFIELDS => http_build_query($params, '', '&'),
                CURLOPT_RETURNTRANSFER => true,
                CURLOPT_TIMEOUT => 10,
                CURLOPT_SSL_VERIFYPEER => true,
                CURLOPT_SSL_VERIFYHOST => 2,
            ]);

            $result = curl_exec($ch);

            if ($result === false) {
                $error = curl_error($ch);
                throw new \RuntimeException('CMQ HTTP 请求失败: ' . $error, 500);
            }

            return (string)$result;
        } finally {
            curl_close($ch);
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
     * 判断一个异常是否为可忽略的业务级错误（例如队列为空、没有消息、队列不存在等）。
     *
     */
    public static function isRecoverableCmqError(Throwable $e): bool
    {
        $message = strtolower($e->getMessage());

        foreach (['not found', 'no message', 'not exist', 'empty'] as $keyword) {
            if (str_contains($message, $keyword)) {
                return true;
            }
        }
        return false;
    }
}