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
    public ThreadPoolExecutor minioDispatcherThreadPool() {
        return new ThreadPoolExecutor(Runtime.getRuntime().availableProcessors(),
                Runtime.getRuntime().availableProcessors() << 2,
                30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(2048),
                new DefaultThreadFactory("minio-dispatcher-thread"),
                new ThreadPoolExecutor.CallerRunsPolicy()
        );
    }

}
