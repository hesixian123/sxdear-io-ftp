package com.sxdear.io.ftp.config;

import com.sxdear.io.ftp.bean.DefaultThreadFactory;
import com.sxdear.io.ftp.constants.Constants;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Configuration
public class ThreadPoolConfig {

    @Bean
    public ThreadPoolExecutor filePartThreadPool() {
        return new ThreadPoolExecutor(Runtime.getRuntime().availableProcessors(),
                Runtime.getRuntime().availableProcessors() << 2,
                30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(2048),
                new DefaultThreadFactory("file-part-thread"),
                new ThreadPoolExecutor.CallerRunsPolicy()
        );
    }

    @Bean
    public ThreadPoolExecutor completableFutureThreadPool() {
        return new ThreadPoolExecutor(Runtime.getRuntime().availableProcessors(),
                Runtime.getRuntime().availableProcessors() << 2,
                30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(2048),
                new DefaultThreadFactory("completable-future-thread"),
                new ThreadPoolExecutor.AbortPolicy()
        );
    }

    @Bean
    public ThreadPoolExecutor minioDispatcherThreadPool(ThreadPoolProperties threadPoolProperties) {
        ThreadPoolProperties.ThreadInfo dispatcher = threadPoolProperties.getDispatcher();
        return new ThreadPoolExecutor(dispatcher.getCore(),
                dispatcher.getMax(),
                30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(dispatcher.getSize()),
                new DefaultThreadFactory("minio-dispatcher-thread"),
                new ThreadPoolExecutor.CallerRunsPolicy()
        );
    }

    @Bean
    public ThreadPoolTaskExecutor fluxPool() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(Constants.CORE);
        executor.setMaxPoolSize(Constants.CORE);
        executor.setQueueCapacity(Constants.DEFAULT_THREAD_POOL_SIZE);
        executor.setThreadNamePrefix("monitor-flux-thread-");
        executor.initialize();
        return executor;
    }

}
