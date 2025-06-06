package com.sxdear.io.ftp.config;

import com.sxdear.io.ftp.constants.Constants;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.util.Objects;

@Getter
@Setter
@Configuration
@ConfigurationProperties(prefix = "data.gather.ftp")
public class IFTPProperties {

    private Double expireTimeRate;
    private String readTimeout;
    private String connectTimeout;
    private String bufferSize;
    private String minorMajorThreshold;
    private Integer deadRetry;
    private Integer threadMaxCount;
    private Part part;
    private ActiveMode activeMode;

    public Double getExpireTimeRate() {
        if (Objects.isNull(expireTimeRate)) {
            return Constants.DEFAULT_FTP_EXPIRE_TIME_RATE;
        } else {
            if (expireTimeRate < 0) {
                return Constants.DEFAULT_FTP_EXPIRE_TIME_ALWAYS;
            } else {
                return Math.max(1D, expireTimeRate);
            }
        }
    }

    public Duration getReadTimeout() {
        return StringUtils.isBlank(readTimeout) ? Duration.parse(Constants.DEFAULT_FTP_READ_TIMEOUT) : Duration.parse(readTimeout);
    }

    public Duration getConnectTimeout() {
        return StringUtils.isBlank(connectTimeout) ? Duration.parse(Constants.DEFAULT_FTP_CONNECT_TIMEOUT) : Duration.parse(connectTimeout);
    }

    public Long getBufferSize() {
        return StringUtils.isBlank(bufferSize) ?
                DataSize.parse(Constants.DEFAULT_FTP_BUFFER_SIZE).toBytes() :
                Math.max(DataSize.parse(bufferSize).toBytes(), DataSize.parse(Constants.DEFAULT_FTP_BUFFER_SIZE).toBytes());
    }

    public Long getMinorMajorThreshold() {
        return StringUtils.isBlank(minorMajorThreshold) ?
                DataSize.parse(Constants.DEFAULT_FTP_MINOR_MAJOR_THRESHOLD).toBytes() :
                Math.max(DataSize.parse(minorMajorThreshold).toBytes(), DataSize.parse(Constants.DEFAULT_FTP_MINOR_MAJOR_THRESHOLD).toBytes());
    }

    public Part getPart() {
        return Objects.isNull(part) ? new Part() : part;
    }

    public ActiveMode getActiveMode() {
        return Objects.isNull(activeMode) ? new ActiveMode() : activeMode;
    }

    public Integer getDeadRetry() {
        return Objects.isNull(deadRetry) ?
                Constants.DEFAULT_FTP_DEAD_RETRY :
                Math.max(deadRetry, Constants.DEFAULT_FTP_DEAD_RETRY);
    }
    public Integer getThreadMaxCount() {
        return Objects.isNull(threadMaxCount) ?
                Constants.CORE << 1 :
                Math.max(threadMaxCount, Constants.CORE);
    }

    @Setter
    public static class Part {

        private String baseChunkSize;

        private Integer baseChunkCount;

        private Integer retryMaxCount;

        public Long getBaseChunkSize() {
            return StringUtils.isBlank(baseChunkSize) ?
                    DataSize.parse(Constants.DEFAULT_FTP_BASE_CHUNK_SIZE).toBytes() :
                    Math.max(DataSize.parse(baseChunkSize).toBytes(), DataSize.parse(Constants.DEFAULT_FTP_BASE_CHUNK_SIZE).toBytes());
        }

        public Integer getBaseChunkCount() {
            return Objects.isNull(baseChunkCount) ?
                    Constants.DEFAULT_FTP_BASE_CHUNK_COUNT :
                    Math.max(baseChunkCount, Constants.DEFAULT_FTP_BASE_CHUNK_COUNT);
        }

        public Integer getRetryMaxCount() {
            return Objects.isNull(retryMaxCount) ?
                    Constants.DEFAULT_FTP_RETRY_MAX_COUNT :
                    Math.max(retryMaxCount, Constants.DEFAULT_FTP_RETRY_MAX_COUNT);
        }
    }

    @Setter
    public static class ActiveMode {

        private Integer minPort;

        private Integer maxPort;

        public Integer getMinPort() {
            return Objects.isNull(minPort) ? Constants.DEFAULT_FTP_ACTIVE_MODEL_MIN_PORT : minPort;
        }

        public Integer getMaxPort() {
            return Objects.isNull(maxPort) ? Constants.DEFAULT_FTP_ACTIVE_MODEL_MAX_PORT : maxPort;
        }
    }
}
