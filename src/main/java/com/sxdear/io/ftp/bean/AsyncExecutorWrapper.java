package com.sxdear.io.ftp.bean;

import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Async;

import java.util.concurrent.CompletableFuture;

/**
 * 异步执行器抽象类
 */
@Slf4j
public class AsyncExecutorWrapper {

    @Async
    public void execute(IExecute iExecute) {
        iExecute.execute();
    }

    @Async
    public <V> CompletableFuture<V> apply(IFunction<V> iFunction) {
        try {
            return CompletableFuture.completedFuture(iFunction.apply());
        } catch (Exception e) {
            CompletableFuture<V> future = new CompletableFuture<>();
            future.completeExceptionally(e);
            return future;
        }
    }

    @FunctionalInterface
    public interface IExecute {

        void execute();
    }

    @FunctionalInterface
    public interface IFunction<V> {

        V apply();
    }

    public static class AsyncExecutorException extends RuntimeException {
        public AsyncExecutorException(String message) {
            super(message);
        }

        public AsyncExecutorException(String message, Throwable cause) {
            super(message, cause);
        }
    }

}
