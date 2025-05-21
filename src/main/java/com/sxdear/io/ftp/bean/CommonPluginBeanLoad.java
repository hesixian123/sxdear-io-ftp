package com.sxdear.io.ftp.bean;

import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Role;
import org.springframework.scheduling.annotation.EnableAsync;

/**
 * 公共插件实例加载
 */
@EnableAsync
@Configuration
@AutoConfigureAfter(CommonConfigPluginLoad.class)
public class CommonPluginBeanLoad {

    /**
     * 异步执行器
     * <p>
     *     可通过 {@link AsyncExecutorHandler} 直接调用，而无需注入 {@link AsyncExecutorWrapper}
     * </p>
     */
    @Bean
    @Role(BeanDefinition.ROLE_SUPPORT)
    @ConditionalOnMissingBean(AsyncExecutorWrapper.class)
    @ConditionalOnProperty(prefix = "iot.common.plugins", name = "async-executor", havingValue = "enabled", matchIfMissing = true)
    public AsyncExecutorWrapper asyncExecutor() {
        return new AsyncExecutorWrapper();
    }

    /**
     * 事务包装器
     */
    @Bean
    @Role(BeanDefinition.ROLE_SUPPORT)
    @ConditionalOnMissingBean(TransactionWrapper.class)
    @ConditionalOnProperty(prefix = "iot.common.plugins", name = "transaction-wrapper", havingValue = "enabled", matchIfMissing = true)
    public TransactionWrapper transactionWrapper() {
        return new TransactionWrapper() {};
    }

}
