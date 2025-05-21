package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.config.AsyncExecutorProperties;
import lombok.extern.slf4j.Slf4j;
import org.springframework.aop.interceptor.AsyncUncaughtExceptionHandler;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Role;
import org.springframework.scheduling.annotation.AsyncConfigurer;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * 公共插件配置加载
 */
@Slf4j
@Configuration
@EnableConfigurationProperties(AsyncExecutorProperties.class)
public class CommonConfigPluginLoad {

    private AsyncExecutorProperties asyncExecutorProperties;

    @Autowired
    public void setAsyncExecutorProperties(AsyncExecutorProperties asyncExecutorProperties) {
        this.asyncExecutorProperties = asyncExecutorProperties;
    }

    /**
     * 异步执行器配置
     */
    @Bean
    @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
    @ConditionalOnProperty(prefix = "iot.common.plugins", name = "async-executor", havingValue = "enabled", matchIfMissing = true)
    public AsyncConfigurer asyncExecutorConfiguration() {
        return new AsyncConfigurer() {

            /**
             * 异步执行线程池
             */
            @Override
            public Executor getAsyncExecutor() {
                return new ThreadPoolExecutor(asyncExecutorProperties.getCorePoolSize(),
                        asyncExecutorProperties.getMaximumPoolSize(),
                        asyncExecutorProperties.getKeepAliveTime(),
                        asyncExecutorProperties.getUnit(),
                        new ArrayBlockingQueue<>(asyncExecutorProperties.getQueueCapacity()),
                        new DefaultThreadFactory(asyncExecutorProperties.getThreadPrefix()),
                        asyncExecutorProperties.getRejectedPolicyHandler()
                );
            }

            /**
             * 异步执行异常处理器
             */
            @Override
            public AsyncUncaughtExceptionHandler getAsyncUncaughtExceptionHandler() {
                return (ex, method, params) -> {
                    log.error("Async executor exception: method = {}, params = {}", ex.getMessage(), params, ex);
                    throw new AsyncExecutorWrapper.AsyncExecutorException("Async executor exception.", ex);
                };
            }
        };
    }
}
