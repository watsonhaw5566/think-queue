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

use Exception;
use think\queue\Connector;
use think\queue\event\JobFailed;
use think\queue\event\JobProcessed;
use think\queue\event\JobProcessing;
use think\queue\Job;
use think\queue\job\Sync as SyncJob;
use Throwable;
use DateTimeInterface;

class Sync extends Connector
{
    public function size(?string $queue = null): int
    {
        return 0;
    }

    public function pushRaw(string $payload, ?string $queue = null, array $options = []): int
    {
        $delay    = $options['delay'] ?? null;
        $sleepSec = 0;

        if ($delay !== null && $delay !== 0) {
            // Sync 连接器没有持久化队列；在当前进程内 sleep() 模拟延迟，
            // 仅用于开发/演示。生产环境请使用 Redis/Database 连接器。
            if ($delay instanceof DateTimeInterface) {
                $sleepSec = max(0, $delay->getTimestamp() - time());
            } else {
                $sleepSec = max(0, (int) $delay);
            }
        }

        if ($sleepSec > 0) {
            sleep($sleepSec);
        }

        $queueJob = $this->resolveJob($payload, $queue);

        try {
            $this->triggerEvent(new JobProcessing($this->connection, $queueJob));

            $queueJob->fire();

            $this->triggerEvent(new JobProcessed($this->connection, $queueJob));
        } catch (Exception | Throwable $e) {
            $this->triggerEvent(new JobFailed($this->connection, $queueJob, $e));

            throw $e;
        }

        return 0;
    }

    protected function triggerEvent(object $event): void
    {
        $this->app->event->trigger($event);
    }

    public function pop(?string $queue = null): ?Job
    {
        return null;
    }

    protected function resolveJob(string $payload, ?string $queue): Job
    {
        return new SyncJob($this->app, $payload, $this->connection, $queue ?? 'sync');
    }
}
