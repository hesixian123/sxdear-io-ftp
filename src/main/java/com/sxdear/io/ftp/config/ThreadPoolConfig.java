package com.sxdear.io.ftp.config;

import com.sxdear.io.ftp.bean.DefaultThreadFactory;
import com.sxdear.io.ftp.constants.Constants;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Configuration
public class ThreadPoolConfig {

    private IFTPProperties ftpProperties;

    @Autowired
    public void setFtpProperties(IFTPProperties ftpProperties) {
        this.ftpProperties = ftpProperties;
    }

    @Bean
    public ThreadPoolExecutor majorFileGatherThreadPool() {
        int core = Math.max(2, Math.min(Constants.CORE * 2, ftpProperties.getThreadMaxCount() / 2));
        return new ThreadPoolExecutor(core,
                core,
                30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(1024),
                new DefaultThreadFactory("major-gather-thread"),
                new ThreadPoolExecutor.DiscardOldestPolicy()
        );
    }

    @Bean
    public ThreadPoolExecutor minorFileGatherThreadPool() {
        int core = Math.max(4, Math.min(Constants.CORE * 2, ftpProperties.getThreadMaxCount()));
        return new ThreadPoolExecutor(core,
                core,
                30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(2048),
                new DefaultThreadFactory("minor-gather-thread"),
                new ThreadPoolExecutor.DiscardOldestPolicy()
        );
    }

    @Bean
    public ThreadPoolExecutor deadLetterFileGatherThreadPool() {
        int core = Math.max(2, Math.min(Constants.CORE / 2, ftpProperties.getThreadMaxCount()));
        return new ThreadPoolExecutor(core,
                core,
                30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(2048),
                new DefaultThreadFactory("dead-letter-thread"),
                new ThreadPoolExecutor.DiscardOldestPolicy()
        );
    }

    @Bean
    public ThreadPoolExecutor filePartThreadPool() {
        return new ThreadPoolExecutor(Runtime.getRuntime().availableProcessors(),
                Runtime.getRuntime().availableProcessors() << 2,
                30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(2048),
                new DefaultThreadFactory("file-part-thread"),
                new ThreadPoolExecutor.DiscardOldestPolicy()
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
    public ThreadPoolExecutor minioDispatcherThreadPool() {
        return new ThreadPoolExecutor(Runtime.getRuntime().availableProcessors(),
                Runtime.getRuntime().availableProcessors() << 2,
                30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(2048),
                new DefaultThreadFactory("minio-dispatcher-thread"),
                new ThreadPoolExecutor.DiscardOldestPolicy()
        );
    }

}
