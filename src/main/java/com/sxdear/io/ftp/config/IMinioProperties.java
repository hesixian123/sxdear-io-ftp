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
@ConfigurationProperties(prefix = "data.gather.minio")
public class IMinioProperties {
    private String endpoint;
    private String accessKey;
    private String secretKey;
    private String bucketName;
    private String basePath;
    private String baseChunkSize;
    private String preSignatureUrlExpireDays;
    private Connect connect;
    private Request request;

    public Duration getPreSignatureUrlExpireDays() {
        return StringUtils.isBlank(preSignatureUrlExpireDays) ? Duration.parse(Constants.DEFAULT_MINIO_PRE_SIGNATURE_URL_EXPIRE_DAYS) : Duration.parse(preSignatureUrlExpireDays);
    }

    public Integer getBaseChunkSize() {
        return Math.toIntExact(
                StringUtils.isBlank(baseChunkSize) ?
                DataSize.parse(Constants.DEFAULT_MINIO_BASE_CHUNK_SIZE).toBytes() :
                Math.max(DataSize.parse(baseChunkSize).toBytes(), DataSize.parse(Constants.DEFAULT_MINIO_BASE_CHUNK_SIZE).toBytes())
        );
    }

    public Connect getConnect() {
        return Objects.isNull(connect) ? new Connect() : connect;
    }

    public Request getRequest() {
        return Objects.isNull(request) ? new Request() : request;
    }

    @Setter
    public static class Connect {

        private String connectTimeout;
        private String readTimeout;
        private String writeTimeout;
        private Integer retries;

        public Duration getConnectTimeout() {
            return StringUtils.isBlank(this.connectTimeout) ? Duration.parse(Constants.DEFAULT_MINIO_CONNECT_TIMEOUT) : Duration.parse(connectTimeout);
        }

        public Duration getReadTimeout() {
            return StringUtils.isBlank(this.readTimeout) ? Duration.parse(Constants.DEFAULT_MINIO_READ_TIMEOUT) : Duration.parse(readTimeout);
        }

        public Duration getWriteTimeout() {
            return StringUtils.isBlank(this.writeTimeout) ? Duration.parse(Constants.DEFAULT_MINIO_WRITE_TIMEOUT) : Duration.parse(writeTimeout);
        }

        public Integer getRetries() {
            return Objects.isNull(retries) ? Constants.DEFAULT_MINIO_RETRIES : retries;
        }
    }

    @Setter
    public static class Request {

        private Integer maxRequests;

        private Integer maxRequestsPerHost;

        public Integer getMaxRequests() {
            return Objects.isNull(maxRequests) ? Constants.DEFAULT_MINIO_MAX_REQUESTS : Math.max(maxRequests, Constants.DEFAULT_MINIO_MAX_REQUESTS);
        }

        public Integer getMaxRequestsPerHost() {
            return Objects.isNull(maxRequestsPerHost) ? Constants.DEFAULT_MINIO_MAX_REQUESTS_PER_HOST : Math.max(maxRequestsPerHost, Constants.DEFAULT_MINIO_MAX_REQUESTS_PER_HOST);
        }
    }
}
