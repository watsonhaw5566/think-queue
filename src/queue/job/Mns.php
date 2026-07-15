<?php

// +----------------------------------------------------------------------
// | ThinkPHP [ WE CAN DO IT JUST THINK IT ]
// +----------------------------------------------------------------------
// | Copyright (c) 2006-2015 http://thinkphp.cn All rights reserved.
// +----------------------------------------------------------------------
// | Licensed under the Apache License, Version 2.0 )
// +----------------------------------------------------------------------
// | Author: yunwuxin <448901948@qq.com>
// +----------------------------------------------------------------------

namespace think\queue\job;

use think\App;
use think\queue\connector\Mns as MnsQueue;
use think\queue\Job;

class Mns extends Job
{
    protected MnsQueue $mns;

    protected string $job;

    protected string $receiptHandle;

    public function __construct(
        App      $app,
        MnsQueue $mns,
        string   $job,
        string   $receiptHandle,
        string   $connection,
        string   $queue,
    ) {
        $this->app           = $app;
        $this->mns           = $mns;
        $this->job           = $job;
        $this->receiptHandle = $receiptHandle;
        $this->connection    = $connection;
        $this->queue         = $queue;
    }

    public function getJobId(): mixed
    {
        return $this->payload('id');
    }

    public function attempts(): int
    {
        $value = $this->payload('attempts', 0);

        return ((int) $value) + 1;
    }

    public function getRawBody(): string
    {
        return $this->job;
    }

    public function delete(): void
    {
        parent::delete();
        $this->mns->deleteMessage($this->queue, $this->receiptHandle);
    }

    public function release(int $delay = 0): void
    {
        parent::release($delay);

        // 将当前尝试次数写回 payload，以便下一任 worker 能感知到累计的 attempts，
        // 进而使 maxTries / failed 机制正常工作。
        $payload = $this->payload();
        if (!is_array($payload)) {
            $payload = [];
        }
        $payload['attempts'] = $this->attempts();

        $newPayload = json_encode($payload, JSON_UNESCAPED_UNICODE);
        if ($newPayload === false) {
            $newPayload = $this->job;
        }

        $this->mns->releaseMessage($this->queue, $this->receiptHandle, $delay, $newPayload);
    }

    public function getReceiptHandle(): string
    {
        return $this->receiptHandle;
    }
}
