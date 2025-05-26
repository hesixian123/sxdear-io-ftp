package com.sxdear.io.ftp.bean;

import java.util.concurrent.CompletableFuture;

public class Retryable {

    public interface CompletableFutureRetryFunction<T> {

        boolean qualifier(CompletableFuture<T> value);

        CompletableFuture<T> retry();
    }

    public interface RetryFunction<T> {

        boolean qualifier(T value);

        T retry();
    }

    public static <T> T completableFutureRetryable(Integer retries, CompletableFutureRetryFunction<T> function) {
        CompletableFuture<T> valueFuture;
        do {
            valueFuture = function.retry();
            retries--;
        } while (function.qualifier(valueFuture) && retries > 0);
        return valueFuture.join();
    }

    public static <T> T retryable(Integer retries, RetryFunction<T> function) {
        T value;
        do {
            value = function.retry();
            retries--;
        } while (function.qualifier(value) && retries > 0);
        return value;
    }
}
