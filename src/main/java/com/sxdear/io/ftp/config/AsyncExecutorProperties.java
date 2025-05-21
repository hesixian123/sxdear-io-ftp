package com.sxdear.io.ftp.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 异步执行器配置
 */
@ConfigurationProperties(prefix = "iot.common.plugins.async-executor")
public class AsyncExecutorProperties extends ThreadPoolCommonProperties {
}
