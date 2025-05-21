package com.sxdear.io.ftp.bean;

import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.*;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * 线程池执行器包装。
 * <p> 自定义线程池执行器包装，对任务列表切割并执行。
 * <p> {@link ThreadPoolExecutorWrapper} 自定义 core = Runtime.getRuntime().availableProcessors() 的线程池 {@link ThreadPoolExecutorWrapper#defaultThreadPoolExecutor}，使用 {@link ThreadPoolExecutorWrapper}
 * 执行多任务处理时建议使用自定义线程池执行器，以防止 {@link ThreadPoolExecutorWrapper#defaultThreadPoolExecutor} 线程池资源耗尽
 */
@Slf4j
public class ThreadPoolExecutorWrapper {

    /**
     * 可用核心数
     */
    private static final int CORE_SIZE = Runtime.getRuntime().availableProcessors();

    private static final int DEFAULT_TIMEOUT = 30;

    private static final TimeUnit DEFAULT_TIMEOUT_UNIT = TimeUnit.SECONDS;

    private static final int DEFAULT_QUEUE_CAPACITY = 1024;

    /**
     * 默认线程池执行器
     */
    private static final ThreadPoolExecutor defaultThreadPoolExecutor = new ThreadPoolExecutor(CORE_SIZE,
            CORE_SIZE << 1,
            DEFAULT_TIMEOUT, DEFAULT_TIMEOUT_UNIT,
            new ArrayBlockingQueue<>(DEFAULT_QUEUE_CAPACITY),
            new DefaultThreadFactory("default-thread-pool-"),
            new ThreadPoolExecutor.CallerRunsPolicy()
    );
    public static final String SIMPLE_MULTI_TASK_EXECUTOR_TIMEOUT = "Multi task executor timeout.";

    /**
     * 多任务执行器。使用 {@link ThreadPoolExecutorWrapper} 默认线程池执行器，线程会等待任务全部完成
     * @param params 任务参数
     * @param task 自定义执行任务
     */
    public static <T> void neverMultiTaskExecutor(List<T> params, NormalTaskWrapper<T> task) {
        int step = step(params.size(), CORE_SIZE);
        neverMultiTaskExecutor(params, step, task);
    }

    /**
     * 多任务执行器。使用 {@link ThreadPoolExecutorWrapper} 默认线程池执行器，线程会等待任务全部完成
     * @param params 任务参数列表
     * @param step 列表分割步长
     * @param task 自定义执行任务
     */
    public static <T> void neverMultiTaskExecutor(List<T> params, int step, NormalTaskWrapper<T> task) {
        neverMultiTaskExecutor(params, step, DEFAULT_TIMEOUT, DEFAULT_TIMEOUT_UNIT, task);
    }

    /**
     * 多任务执行器。使用 {@link ThreadPoolExecutorWrapper} 默认线程池执行器，线程会等待任务全部完成
     * @param params 任务参数列表
     * @param step 列表分割步长
     * @param task 自定义执行任务
     * @param timeout 超时时间
     * @param unit 超时单位
     */
    public static <T> void neverMultiTaskExecutor(List<T> params, int step, long timeout, TimeUnit unit, NormalTaskWrapper<T> task) {
        neverMultiTaskExecutor(params, step, ThreadPoolExecutorWrapper.defaultThreadPoolExecutor, timeout, unit, task);
    }


    /**
     * <p>多任务执行器。</p>
     * 使用 {@link ExecutorService} 自定义线程池执行器，线程会在指定时间内等待任务全部完成，否则会超时
     * @param params 任务参数列表
     * @param step 列表分割步长
     * @param task 自定义执行任务
     * @param threadPoolExecutor 自定义线程池执行器
     * @param timeout 超时时间
     * @param unit 超时单位
     */
    public static <T> void neverMultiTaskExecutor(List<T> params, int step, ExecutorService threadPoolExecutor, long timeout, TimeUnit unit, NormalTaskWrapper<T> task) {
        List<List<T>> partitions = subarea(params, step);
        CountDownLatch countDownLatch = new CountDownLatch(partitions.size());
        for (List<T> partition : partitions) {
            threadPoolExecutor.execute(() -> {
                for (T param : partition) {
                    task.execute(param);
                }
                countDownLatch.countDown();
            });
        }
        boolean await = interruptCurrentThread(timeout, unit, countDownLatch);
        if (await) {
            log.debug("Multi task executor over. task size = {}", params.size());
        } else {
            log.error(SIMPLE_MULTI_TASK_EXECUTOR_TIMEOUT);
            throw new ThreadPoolExecutorWrapperException(SIMPLE_MULTI_TASK_EXECUTOR_TIMEOUT);
        }
    }


    /**
     * <p>多任务执行器。</p>
     * 使用 {@link ThreadPoolExecutorWrapper} 默认线程池执行器，线程会等待任务全部完成
     * @param params 任务参数列表
     * @param task 自定义执行任务
     */
    public static <T> void alwaysMultiTaskExecutor(List<T> params, NormalTaskWrapper<T> task) {
        alwaysMultiTaskExecutor(params, ThreadPoolExecutorWrapper.defaultThreadPoolExecutor, task);
    }

    /**
     * <p>多任务执行器。</p>
     * 使用 {@link ExecutorService} 自定义线程池执行器，线程会等待任务全部完成，不会超时
     * @param params 任务参数列表
     * @param task 自定义执行任务
     * @param threadPoolExecutor 自定义线程池执行器
     */
    public static <T> void alwaysMultiTaskExecutor(List<T> params, ExecutorService threadPoolExecutor, NormalTaskWrapper<T> task) {
        int step = step(params.size(), ((ThreadPoolExecutor) threadPoolExecutor).getCorePoolSize());
        List<List<T>> partitions = subarea(params, step);
        CountDownLatch countDownLatch = new CountDownLatch(partitions.size());
        for (List<T> partition : partitions) {
            threadPoolExecutor.execute(() -> {
                try {
                    for (T param : partition) {
                        task.execute(param);
                    }
                } catch (Exception e) {
                    // 捕获并处理子线程中的异常
                    log.error("子线程执行过程中发生异常", e);
                    //throw new BusinessException(ResultCode.REQUEST_PARAMETER_ERROR,e.getMessage());
                } finally {
                    countDownLatch.countDown();
                }
            });
        }
        interruptCurrentThread(countDownLatch);
        log.debug("Multi task executor over. task size = {}", params.size());
    }














    /**
     * <p>多任务执行器。</p>
     * 使用 {@link ThreadPoolExecutorWrapper} 默认线程池执行器，线程会等待任务全部完成并返回 {@link CompletableFuture} 执行结果，指定超时时间内未完成则抛出 {@link ThreadPoolExecutorWrapperException} 异常
     * @param params 任务参数
     * @param task 执行任务
     */
    public static <T, R> List<CompletableFuture<R>> neverMultiFutureTaskExecutor(List<T> params, FutureTaskWrapper<T, R> task) {
        int step = step(params.size(), CORE_SIZE);
        return neverMultiFutureTaskExecutor(params, step, DEFAULT_TIMEOUT, DEFAULT_TIMEOUT_UNIT, task);
    }

    /**
     * <p>多任务执行器。</p>
     * 使用 {@link ThreadPoolExecutorWrapper} 默认线程池执行器，线程会等待任务全部完成并返回 {@link CompletableFuture} 执行结果，指定超时时间内未完成则抛出 {@link ThreadPoolExecutorWrapperException} 异常
     * @param params 任务参数列表
     * @param step 列表分割步长
     * @param task 执行任务
     * @param timeout 超时时间
     * @param unit 超时单位
     */
    public static <T, R> List<CompletableFuture<R>> neverMultiFutureTaskExecutor(List<T> params, int step, long timeout, TimeUnit unit, FutureTaskWrapper<T, R> task) {
        return neverMultiFutureTaskExecutor(params, step, ThreadPoolExecutorWrapper.defaultThreadPoolExecutor, timeout, unit, task);
    }

    /**
     * <p>多任务执行器。</p>
     * 使用 {@link ExecutorService} 自定义线程池执行器，线程会等待任务全部完成并返回 {@link CompletableFuture} 执行结果，指定超时时间内未完成则抛出 {@link ThreadPoolExecutorWrapperException} 异常
     * @param params 任务参数
     * @param step 列表分割步长
     * @param task 执行任务
     * @param threadPoolExecutor 自定义线程池执行器
     * @param timeout 超时时间
     * @param unit 超时单位
     */
    public static <T, R> List<CompletableFuture<R>> neverMultiFutureTaskExecutor(List<T> params, int step, ExecutorService threadPoolExecutor, long timeout, TimeUnit unit, FutureTaskWrapper<T, R> task) {
        List<List<T>> partitions = subarea(params, step);
        CountDownLatch countDownLatch = new CountDownLatch(partitions.size());
        List<CompletableFuture<R>> futureList = new CopyOnWriteArrayList<>();
        for (List<T> partition : partitions) {
            threadPoolExecutor.submit(() -> {
                List<CompletableFuture<R>> futures = partition.stream().map(task::submit).collect(Collectors.toList());
                futureList.addAll(futures);
                countDownLatch.countDown();
            });
        }
        boolean await = interruptCurrentThread(timeout, unit, countDownLatch);
        if (await) {
            log.debug("Multi task executor over. task size = {}", params.size());
            return futureList;
        } else {
            log.error(SIMPLE_MULTI_TASK_EXECUTOR_TIMEOUT);
            throw new ThreadPoolExecutorWrapperException(SIMPLE_MULTI_TASK_EXECUTOR_TIMEOUT);
        }
    }



    /**
     * <p>多任务执行器。</p>
     * 使用 {@link ThreadPoolExecutorWrapper} 默认线程池执行器，线程会等待任务全部完成并返回 {@link CompletableFuture} 执行结果，不会超时
     * @param params 任务参数列表
     * @param task 执行任务
     */
    public static <T, R> List<CompletableFuture<R>> alwaysMultiFutureTaskExecutor(List<T> params, FutureTaskWrapper<T, R> task) {
        return alwaysMultiFutureTaskExecutor(params, ThreadPoolExecutorWrapper.defaultThreadPoolExecutor, task);
    }

    /**
     * <p>多任务执行器。</p>
     * 使用 {@link ExecutorService} 自定义线程池执行器，线程会等待任务全部完成并返回 {@link CompletableFuture} 执行结果，不会超时
     * @param params 任务参数
     * @param task 执行任务
     * @param threadPoolExecutor 自定义线程池执行器
     */
    public static <T, R> List<CompletableFuture<R>> alwaysMultiFutureTaskExecutor(List<T> params, ExecutorService threadPoolExecutor, FutureTaskWrapper<T, R> task) {
        int step = step(params.size(), ((ThreadPoolExecutor) threadPoolExecutor).getCorePoolSize());
        List<List<T>> partitions = subarea(params, step);
        CountDownLatch countDownLatch = new CountDownLatch(partitions.size());
        List<CompletableFuture<R>> futureList = new CopyOnWriteArrayList<>();
        for (List<T> partition : partitions) {
            threadPoolExecutor.submit(() -> {
                List<CompletableFuture<R>> futures = partition.stream().map(task::submit).map(
                        t -> t.handle(
                                (r, e) -> {
                                    if (e != null) {
                                        log.error("Thread pool executor exception.", e);
                                    }
                                    return r;
                                }
                        )
                ).collect(Collectors.toList());
                futureList.addAll(futures);
                countDownLatch.countDown();
            });
        }
        interruptCurrentThread(countDownLatch);
        log.debug("Multi task executor over. task size = {}", params.size());
        return futureList;
    }

    /**
     * 任务分区
     * @param list 总任务列表
     * @param step 步长
     * @return 分区任务
     */
    private static <T> List<List<T>> subarea(List<T> list, int step) {
        return IntStream.range(0, step > 0 ? (list.size() + step - 1) / step : 1)
                .mapToObj(i -> list.subList(i * step, Math.min(list.size(), (i + 1) * step)))
                .collect(Collectors.toList());
    }

    /**
     * 计算步长
     * @param totalTaskSize 任务总数
     * @param coreThreadSize 核心线程数
     * @return 步长
     */
    private static int step(int totalTaskSize, int coreThreadSize) {
        return  (int) Math.ceil((double) totalTaskSize / coreThreadSize);
    }

    /**
     * 处理 {@link CountDownLatch} 等待任务完成
     * @param timeout 超时时间
     * @param unit 时间单位
     * @param countDownLatch {@link CountDownLatch} 对象
     * @return 任务是否完成
     */
    private static boolean interruptCurrentThread(long timeout, TimeUnit unit, CountDownLatch countDownLatch) {
        try {
            return countDownLatch.await(timeout, unit);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ThreadPoolExecutorWrapperException(e.getMessage());
        }
    }

    /**
     * 处理 {@link CountDownLatch} 等待任务完成
     * @param countDownLatch {@link CountDownLatch} 对象
     */
    private static void interruptCurrentThread(CountDownLatch countDownLatch) {
        try {
            countDownLatch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ThreadPoolExecutorWrapperException(e.getMessage());
        }
    }

    /**
     * 普通任务包装器
     */
    @FunctionalInterface
    public interface NormalTaskWrapper<T> {

        void execute(T task);
    }

    /**
     * {@link CompletableFuture} 任务包装器
     * @param <T>
     * @param <R>
     */
    @FunctionalInterface
    public interface FutureTaskWrapper<T, R> {

        CompletableFuture<R> submit(T task);
    }

    /**
     * {@link ThreadPoolExecutorWrapper} 自定义异常
     */
    public static class ThreadPoolExecutorWrapperException extends RuntimeException {

        public ThreadPoolExecutorWrapperException(String message) {
            super(message);
        }

        public ThreadPoolExecutorWrapperException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
