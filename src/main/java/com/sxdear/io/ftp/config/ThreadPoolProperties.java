package com.sxdear.io.ftp.config;

import com.sxdear.io.ftp.constants.Constants;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import java.util.Objects;

/**
 * 采集实例线程池配置信息
 */
@Setter
@Configuration
@ConfigurationProperties(prefix = "data.gather.thread-pool")
public class ThreadPoolProperties {

    /**
     * 采集实例小文件处理线程池
     */
    private ThreadInfo minor;

    /**
     * 采集实例大文件处理线程池
     */
    private ThreadInfo major;

    /**
     * 采集实例死信队列处理线程池
     */
    private ThreadInfo dead;

    /**
     * Minio OkHttp 实例 Dispatcher 线程池
     */
    private ThreadInfo dispatcher;

    public ThreadInfo getMinor() {
        return Objects.nonNull(minor) ? minor : new ThreadInfo()
                .core(Constants.ThreadConstants.DEFAULT_MINOR_CORE)
                .max(Constants.ThreadConstants.DEFAULT_MINOR_MAX)
                .size(Constants.ThreadConstants.DEFAULT_MINOR_SIZE);
    }

    public ThreadInfo getMajor() {
        return Objects.nonNull(major) ? major : new ThreadInfo()
                .core(Constants.ThreadConstants.DEFAULT_MAJOR_CORE)
                .max(Constants.ThreadConstants.DEFAULT_MAJOR_MAX)
                .size(Constants.ThreadConstants.DEFAULT_MAJOR_SIZE);
    }

    public ThreadInfo getDead() {
        return Objects.nonNull(dead) ? dead : new ThreadInfo()
                .core(Constants.ThreadConstants.DEFAULT_DEAD_CORE)
                .max(Constants.ThreadConstants.DEFAULT_DEAD_MAX)
                .size(Constants.ThreadConstants.DEFAULT_DEAD_SIZE);
    }

    public ThreadInfo getDispatcher() {
        return Objects.nonNull(dispatcher) ? dispatcher : new ThreadInfo()
                .core(Constants.ThreadConstants.DEFAULT_DISPATCHER_CORE)
                .max(Constants.ThreadConstants.DEFAULT_DISPATCHER_MAX)
                .size(Constants.ThreadConstants.DEFAULT_DISPATCHER_SIZE);
    }

    @Setter
    public static class ThreadInfo {

        /**
         * 线程池核心线程数
         */
        private Integer core;

        /**
         * 最大核心数
         */
        private Integer max;

        /**
         * 线程池容量
         */
        private Integer size;

        public Integer getCore() {
            return Objects.nonNull(core) ? core : Constants.CORE;
        }

        public Integer getMax() {
            return Objects.nonNull(max) ? max : Constants.CORE;
        }

        public Integer getSize() {
            return Objects.nonNull(size) ? size : Constants.DEFAULT_THREAD_POOL_SIZE;
        }

        public ThreadInfo core(Integer core) {
            this.core = core;
            return this;
        }

        public ThreadInfo max(Integer max) {
            this.max = max;
            return this;
        }

        public ThreadInfo size(Integer size) {
            this.size = size;
            return this;
        }
    }
}
