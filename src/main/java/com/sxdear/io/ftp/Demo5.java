package com.sxdear.io.ftp;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Demo5 {

    private static final ExecutorService pool = Executors.newFixedThreadPool(8);

    private static final AtomicInteger count = new AtomicInteger();

    private static final ScheduledExecutorService schedule = Executors.newScheduledThreadPool(1);

    public static void main(String[] args) {
        for (int i = 0; i < 100; i++) {
            pool.execute(
                    () -> {
                        FunctionInvoke.invoke("m", s1 -> {
                            FunctionInvoke.invoke("c", s2 -> {
                                try {
                                    if (System.currentTimeMillis() % 7 == 0) {
                                        throw new RuntimeException("ERROR：" + Thread.currentThread().getName());
                                    } else {
                                        System.out.println(s2);
                                    }
                                } catch (Exception e) {
                                    throw new RuntimeException("throw exception");
                                }
                            });
                            System.out.println(s1);
                            count.incrementAndGet();
                        });
                    }
            );
        }

        schedule.scheduleWithFixedDelay(
                () -> {
                    System.out.println("------------" + count.get());
                }, 1, 5, TimeUnit.SECONDS
        );

    }

    public static class FunctionInvoke {

        public static void invoke(String p, IFunction function) {
            function.accept(p);
        }
    }

    public interface IFunction {

        void accept(String s);
    }
}
