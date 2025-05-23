package com.sxdear.io.ftp.config;

import com.sxdear.io.ftp.constants.Constants;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import java.util.Objects;

@Setter
@Configuration
@ConfigurationProperties(prefix = "data.gather.thread-pool")
public class ThreadPoolProperties {

    private ThreadInfo minor;
    private ThreadInfo major;
    private ThreadInfo dead;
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

        private Integer core;

        private Integer max;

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
