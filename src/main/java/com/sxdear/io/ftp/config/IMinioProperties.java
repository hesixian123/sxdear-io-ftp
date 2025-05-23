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

    /**
     * Minio 连接端点
     */
    private String endpoint;

    /**
     * Minio 访问密钥
     */
    private String accessKey;

    /**
     * Minio 私密密钥
     */
    private String secretKey;

    /**
     * Minio 桶名称
     */
    private String bucketName;

    /**
     * Minio 文件上传基础路径
     */
    private String basePath;

    /**
     * Minio 大文件分片基础大小
     */
    private String baseChunkSize;

    /**
     * Minio 上传文件预签名 url 过期时间
     */
    private String preSignatureUrlExpireDays;

    /**
     * Minio 连接配置
     */
    private Connect connect;

    /**
     * Minio 客户端请求配置
     */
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

        /**
         * Minio 客户端连接超时时间
         */
        private String connectTimeout;

        /**
         * Minio 数据读取超时时间
         */
        private String readTimeout;

        /**
         * Minio 数据写入超时时间
         */
        private String writeTimeout;

        /**
         * Minio 请求失败重试次数
         */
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

        /**
         * Minio 请求最大并发数
         */
        private Integer maxRequests;

        /**
         * Minio 单主机最大请求并发数
         */
        private Integer maxRequestsPerHost;

        public Integer getMaxRequests() {
            return Objects.isNull(maxRequests) ? Constants.DEFAULT_MINIO_MAX_REQUESTS : Math.max(maxRequests, Constants.DEFAULT_MINIO_MAX_REQUESTS);
        }

        public Integer getMaxRequestsPerHost() {
            return Objects.isNull(maxRequestsPerHost) ? Constants.DEFAULT_MINIO_MAX_REQUESTS_PER_HOST : Math.max(maxRequestsPerHost, Constants.DEFAULT_MINIO_MAX_REQUESTS_PER_HOST);
        }
    }
}
