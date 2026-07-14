<?php

namespace think\queue;

use DateTimeInterface;
use think\queue\Connector;

/**
 * 待投递任务包装器 —— 为 push() 提供 ->delay() 链式语法。
 *
 * ```php
 * Queue::push(new SendEmail);               // 立即投递（对象析构时）
 * Queue::push(new SendEmail)->delay(30);    // 延迟 30 秒投递
 * ```
 */
class PendingDispatch
{
    protected Connector $connector;

    /** @var object|string */
    protected $job;

    /** @var mixed */
    protected $data;

    protected ?string $queue;

    /** @var DateTimeInterface|int|null */
    protected $delay = null;

    protected bool $dispatched = false;

    /**
     * @param object|string $job
     * @param mixed $data
     */
    public function __construct(Connector $connector, $job, $data = '', ?string $queue = null)
    {
        $this->connector = $connector;
        $this->job       = $job;
        $this->data      = $data;
        $this->queue     = $queue;
    }

    /**
     * 设置延迟并立即触发真实投递。
     *
     * @param DateTimeInterface|int|null $delay
     * @return mixed
     */
    public function delay(DateTimeInterface|int|null $delay): mixed
    {
        $this->delay = $delay;
        return $this->dispatch();
    }

    /**
     * 手动触发投递（幂等）。
     */
    public function dispatch(): mixed
    {
        if ($this->dispatched) {
            return null;
        }

        $this->dispatched = true;

        $payload = $this->connector->createPayload($this->job, $this->data);

        $options = [];
        if ($this->delay !== null) {
            $options['delay'] = $this->delay;
        } elseif (is_object($this->job) && isset($this->job->delay)) {
            $options['delay'] = $this->job->delay;
        }

        return $this->connector->pushRaw($payload, $this->queue, $options);
    }

    public function __destruct()
    {
        $this->dispatch();
    }
}