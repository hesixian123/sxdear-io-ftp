package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.constants.Constants;
import com.sxdear.io.ftp.exceptions.IFTPException;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.Supplier;

public class Retryable {

    public static <T> T retryable(Integer retries, Function<T, Boolean> qualifier, Supplier<T> retry) {
        return retryable(retries, Constants.DEFAULT_RETRYABLE_DELAY_TIME, qualifier, retry);
    }

    public static <T> T retryable(Integer retries, Duration delay, Function<T, Boolean> qualifier, Supplier<T> retry) {
        return retryable(retries, delay, Constants.DEFAULT_RETRYABLE_DELAY_TIME_RATE, qualifier, retry);
    }

    public static <T> T retryable(Integer retries, Duration delay, Double rate, Function<T, Boolean> qualifier, Supplier<T> retry) {
        T value;
        boolean shouldRetry;
        do {
            value = retry.get();
            shouldRetry = qualifier.apply(value);
            if (shouldRetry) {
                delay = Duration.ofMillis(computeDelayTime(delay, rate));
                delayWaite(delay.toMillis());
                retries--;
            }
        } while (shouldRetry && retries > 0);
        return value;
    }

    public static <T> T retryableCompletableFuture(Integer retries, Function<CompletableFuture<T>, Boolean> qualifier, Supplier<CompletableFuture<T>> retry) {
        return retryableCompletableFuture(retries, Constants.DEFAULT_RETRYABLE_DELAY_TIME, qualifier, retry);
    }

    public static <T> T retryableCompletableFuture(Integer retries, Duration delay, Function<CompletableFuture<T>, Boolean> qualifier, Supplier<CompletableFuture<T>> retry) {
        return retryableCompletableFuture(retries, delay, Constants.DEFAULT_RETRYABLE_DELAY_TIME_RATE, qualifier, retry);
    }

    public static <T> T retryableCompletableFuture(Integer retries, Duration delay, Double rate, Function<CompletableFuture<T>, Boolean> qualifier, Supplier<CompletableFuture<T>> retry) {
        CompletableFuture<T> valueFuture;
        boolean shouldRetry;
        do {
            valueFuture = retry.get();
            shouldRetry = qualifier.apply(valueFuture);
            if (shouldRetry) {
                delay = Duration.ofMillis(computeDelayTime(delay, rate));
                retries--;
                delayWaite((delay = Duration.ofMillis(computeDelayTime(delay, rate))).toMillis());
            }
        } while (qualifier.apply(valueFuture) && retries > 0);
        return valueFuture.join();
    }

    private static long computeDelayTime(Duration delay, Double rate) {
        return Math.max(
                Constants.DEFAULT_RETRYABLE_DELAY_MIN_TIME.toMillis(), Math.min(
                        (long) Math.ceil(delay.toMillis() * rate), Constants.DEFAULT_RETRYABLE_DELAY_MAX_TIME.toMillis()
                )
        );
    }

    private static void delayWaite(Long delay) {
        try {
            Thread.sleep(delay);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IFTPException(e);
        }
    }
}
