package com.sxdear.io.ftp.bean;

import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;

import java.security.NoSuchAlgorithmException;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * 使用 {@link RedissonClient} 实现的分布式锁
 */
public class ILock implements AutoCloseable {

    private static final Logger log = Logger.getLogger(ILock.class.getName());

    private final RLock lock;

    public ILock(RLock lock) {
        this.lock = lock;
    }

    @Override
    public void close() {
        if (Objects.nonNull(lock) && lock.isLocked() && lock.isHeldByCurrentThread()) {
            lock.unlock();
        }
    }

    public static <R> R lock(RedissonClient redissonClient, String key, long waitTime, long leaseTime, TimeUnit unit, LockCallback<R> callback) {
        try (ILock iLock = new ILock(redissonClient.getLock(key))) {
            try {
                boolean tryLock = iLock.lock.tryLock(waitTime, leaseTime, unit);
                if (tryLock) {
                    return callback.apply();
                }
            } catch (InterruptedException e) {
                log.log(Level.SEVERE, String.format("Key [%s] failed to lock", key) , e);
                Thread.currentThread().interrupt();
            }
        }
        throw new ILockException("Key [" + key + "] failed to lock");
    }


    public static void lock(RedissonClient redissonClient, String key, long waitTime, long leaseTime, TimeUnit unit, LockExecute execute) {
        try (ILock iLock = new ILock(redissonClient.getLock(key))) {
            try {
                boolean tryLock = iLock.lock.tryLock(waitTime, leaseTime, unit);
                if (tryLock) {
                    execute.execute();
                }
            } catch (InterruptedException | NoSuchAlgorithmException e) {
                log.log(Level.SEVERE, String.format("Key [%s] failed to lock", key) , e);
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * 等待 10秒，使用锁 30秒
     * @param redissonClient {@link RedissonClient} 客户端
     * @param key 分布式加锁 key，与普通 redis key 区分
     * @param callback 回调函数
     */
    public static <R> R lock(RedissonClient redissonClient, String key, LockCallback<R> callback) {
        return lock(redissonClient, key, 10, 30, TimeUnit.SECONDS, callback);
    }

    /**
     * 等待 10秒，使用锁 30秒
     * @param redissonClient {@link RedissonClient} 客户端
     * @param key 分布式加锁 key，与普通 redis key 区分
     * @param execute 回调函数
     */
    public static void lock(RedissonClient redissonClient, String key, LockExecute execute) {
        lock(redissonClient, key, 10, 30, TimeUnit.SECONDS, execute);
    }

    @FunctionalInterface
    public interface LockCallback<R> {

        R apply();
    }

    @FunctionalInterface
    public interface LockExecute {

        void execute() throws NoSuchAlgorithmException;
    }

    public static class ILockException extends RuntimeException {

        public ILockException(String message) {
            super(message);
        }
    }
}
