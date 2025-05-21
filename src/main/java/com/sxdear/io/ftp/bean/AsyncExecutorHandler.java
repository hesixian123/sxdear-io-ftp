package com.sxdear.io.ftp.bean;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * 异步执行器
 */
public class AsyncExecutorHandler {

    private AsyncExecutorHandler() {}

    private static AsyncExecutorWrapper executor;

    static {
        executor = ApplicationContextHelper.getBean(AsyncExecutorWrapper.class);
    }

    public static void execute(AsyncExecutorWrapper.IExecute iExecute) {
        beanInitializeValid();
        executor.execute(iExecute);
    }


    public static <V> CompletableFuture<V> apply(AsyncExecutorWrapper.IFunction<V> iFunction) {
        beanInitializeValid();
        return executor.apply(iFunction);
    }

    private static void beanInitializeValid() {
        if (Objects.isNull(executor)) {
            synchronized (AsyncExecutorHandler.class) {
                if (Objects.isNull(executor)) {
                    executor = ApplicationContextHelper.getBean(AsyncExecutorWrapper.class);
                }
            }
            if (Objects.isNull(executor)) {
                throw new AsyncExecutorWrapper.AsyncExecutorException("Bean " + AsyncExecutorWrapper.class.getName() + " not initialized");
            }
        }
    }
}
