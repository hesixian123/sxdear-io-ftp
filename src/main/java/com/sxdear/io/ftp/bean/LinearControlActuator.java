package com.sxdear.io.ftp.bean;

import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * 线性控制执行器
 * @param <T> 任务类型
 */
@Slf4j
public class LinearControlActuator<T> {

    private final ConcurrentLinkedQueue<T> taskQueue = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean isRunning = new AtomicBoolean(false);
    private final ExecutorService executor;
    private final Consumer<T> consumer;

    public LinearControlActuator(String prefix, Consumer<T> consumer) {
        this.consumer = consumer;
        this.executor = Executors.newSingleThreadExecutor(new DefaultThreadFactory(prefix));
    }

    public LinearControlActuator(Consumer<T> consumer) {
        this("linear-control-actuator", consumer);
    }

    public void add(T task) {
        taskQueue.offer(task);
        start();
    }

    private void start() {
        if (isRunning.compareAndSet(false, true)) {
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
            isRunning.set(false);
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
