package com.sxdear.io.ftp.config;

import com.sxdear.io.ftp.constants.Constants;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.Objects;

/**
 * 对象池配置
 */
@Setter
@Configuration
@ConfigurationProperties(prefix = "data.gather.object-pool")
public class ObjectPoolProperties {

    /**
     * 最大闲置对象数
     */
    private Integer maxIdle;

    /**
     * 最小闲置对象数
     */
    private Integer minIdle;

    /**
     * 最大对象数
     */
    private Integer maxTotal;

    /**
     * 获取对象最大等待时间
     */
    private String maxWait;

    public Integer getMaxIdle() {
        return Objects.isNull(maxIdle) ? Constants.DEFAULT_OBJECT_POOL_MAX_IDLE : maxIdle;
    }

    public Integer getMinIdle() {
        return Objects.isNull(minIdle) ? Constants.DEFAULT_OBJECT_POOL_MIN_IDLE : minIdle;
    }

    public Integer getMaxTotal() {
        return Objects.isNull(maxTotal) ? Constants.DEFAULT_OBJECT_POOL_MAX_TOTAL : maxTotal;
    }

    public Duration getMaxWait() {
        return StringUtils.isBlank(maxWait) ? Duration.parse(Constants.DEFAULT_OBJECT_POOL_MAX_WAIT) : Duration.parse(maxWait);
    }
}
