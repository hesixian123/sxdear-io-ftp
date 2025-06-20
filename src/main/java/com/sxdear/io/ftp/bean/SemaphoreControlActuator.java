package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.constants.Constants;
import org.apache.commons.collections4.CollectionUtils;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * 信号量控制执行器
 * @param <T> 任务类型
 */
public class SemaphoreControlActuator<T> {

    private final ConcurrentLinkedQueue<T> taskQueue = new ConcurrentLinkedQueue<>();
    private final ExecutorService executor;
    private final AtomicInteger semaphore;
    private final Consumer<T> consumer;

    public SemaphoreControlActuator(Integer semaphore, String prefix, Consumer<T> consumer) {
        this.semaphore = new AtomicInteger(semaphore);
        this.consumer = consumer;
        this.executor = new ThreadPoolExecutor(semaphore,
                semaphore,
                30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(Constants.DEFAULT_THREAD_POOL_SIZE),
                new DefaultThreadFactory(prefix),
                new ThreadPoolExecutor.CallerRunsPolicy()
        );
    }

    public SemaphoreControlActuator(Integer semaphore, Consumer<T> consumer) {
        this(semaphore, "semaphore-control-actuator", consumer);
    }

    public void add(T task) {
        taskQueue.offer(task);
        start();
    }

    private void start() {
        int currentSemaphore  = semaphore.get();
        if (semaphore.compareAndSet(currentSemaphore, currentSemaphore - 1)) {
            executor.execute(this::processTask);
        }
    }

    private void processTask() {
        try {
            while (true) {
                T task = taskQueue.poll();
                if (Objects.nonNull(task)) {
                    consumer.accept(task);
                } else {
                    break;
                }
            }
        } finally {
            semaphore.incrementAndGet();
            if (CollectionUtils.isNotEmpty(taskQueue)) {
                start();
            }
        }
    }

    public void stop() {
        executor.shutdown();
        taskQueue.clear();
    }

    public List<Object> elements() {
        return Arrays.stream(taskQueue.toArray()).toList();
    }
}
