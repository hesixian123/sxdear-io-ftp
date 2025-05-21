package com.sxdear.io.ftp.config;

import com.sxdear.io.ftp.bean.ApplicationContextHelper;
import com.sxdear.io.ftp.bean.AsyncExecutorWrapper;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

import java.lang.reflect.InvocationTargetException;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * 线程池公共配置
 */
@Slf4j
@Setter
public class ThreadPoolCommonProperties {

    /**
     * 核心线程数
     */
    private Integer corePoolSize;

    /**
     * 最大线程数
     */
    private Integer maximumPoolSize;

    /**
     * 额外线程活跃时长
     */
    private Long keepAliveTime;

    /**
     * 活跃时长单位
     */
    private TimeUnit unit;

    /**
     * 线程池队列大小
     */
    private Integer queueCapacity;

    /**
     * 线程前缀
     */
    private String threadPrefix;

    /**
     * 拒绝策略
     */
    private String rejectedPolicy;

    public Integer getCorePoolSize() {
        return Objects.nonNull(corePoolSize) ? corePoolSize : Runtime.getRuntime().availableProcessors();
    }

    public Integer getMaximumPoolSize() {
        return Objects.nonNull(maximumPoolSize) ? maximumPoolSize : Runtime.getRuntime().availableProcessors() << 2;
    }

    public Long getKeepAliveTime() {
        return Objects.nonNull(keepAliveTime) ? keepAliveTime : 30L;
    }

    public TimeUnit getUnit() {
        return Objects.nonNull(unit) ? unit : TimeUnit.SECONDS;
    }

    public Integer getQueueCapacity() {
        return Objects.nonNull(queueCapacity) ? queueCapacity : 2048;
    }

    public String getThreadPrefix() {
        return StringUtils.isNotBlank(threadPrefix) ? threadPrefix : "async-executor-thread";
    }

    public String getRejectedPolicy() {
        return Objects.nonNull(rejectedPolicy) ? rejectedPolicy : RejectedPolicyType.CALLER_RUNS_POLICY.name();
    }

    public RejectedExecutionHandler getRejectedPolicyHandler() {
        return RejectedPolicyType.getRejectedExecutionHandlerByName(getRejectedPolicy());
    }

    @FunctionalInterface
    public interface RejectedPolicy {

        RejectedExecutionHandler handler();
    }

    public enum RejectedPolicyType implements RejectedPolicy {

        CALLER_RUNS_POLICY() {

            @Override
            public RejectedExecutionHandler handler() {
                return new ThreadPoolExecutor.CallerRunsPolicy();
            }
        },

        DISCARD_OLDEST_POLICY() {
            @Override
            public RejectedExecutionHandler handler() {
                return new ThreadPoolExecutor.DiscardOldestPolicy();
            }
        },

        ABORT_POLICY() {
            @Override
            public RejectedExecutionHandler handler() {
                return new ThreadPoolExecutor.AbortPolicy();
            }
        },

        DISCARD_POLICY() {
            @Override
            public RejectedExecutionHandler handler() {
                return new ThreadPoolExecutor.DiscardPolicy();
            }
        };

        public static RejectedExecutionHandler getRejectedExecutionHandlerByName(String rejectedPolicyName) {
            return Arrays.stream(values()).filter(
                    policyType -> StringUtils.equals(policyType.name(), rejectedPolicyName)
            ).map(
                    RejectedPolicyType::handler
            ).findFirst().orElseGet(
                    () -> instance(rejectedPolicyName)
            );
        }

        private static RejectedExecutionHandler instance(String definedRejectedPolicyName) {
            try {
                Object bean = ApplicationContextHelper.getBean(definedRejectedPolicyName);
                if (Objects.nonNull(bean) && bean instanceof RejectedExecutionHandler) {
                    return (RejectedExecutionHandler) bean;
                }
                Object obj = Class.forName(definedRejectedPolicyName).getDeclaredConstructor().newInstance();
                if (obj instanceof RejectedExecutionHandler) {
                    return (RejectedExecutionHandler) obj;
                }
                throw new AsyncExecutorWrapper.AsyncExecutorException("Custom defined thread pool rejected policy instance failed. policy class name = " + definedRejectedPolicyName);
            } catch (InstantiationException | IllegalAccessException | InvocationTargetException |
                     NoSuchMethodException | ClassNotFoundException e) {
                throw new AsyncExecutorWrapper.AsyncExecutorException("Custom defined thread pool rejected policy instance failed.", e);
            }
        }
    }
}
