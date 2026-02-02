package com.sxdear.io.ftp.bean;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.Multimap;
import com.google.common.collect.Multimaps;
import com.sxdear.io.ftp.config.IMinioProperties;
import com.sxdear.io.ftp.exceptions.IFTPException;
import io.minio.*;
import io.minio.errors.*;
import io.minio.http.Method;
import io.minio.messages.ListPartsResult;
import io.minio.messages.Part;
import lombok.extern.slf4j.Slf4j;
import okhttp3.ConnectionPool;
import okhttp3.Dispatcher;
import okhttp3.OkHttpClient;
import org.apache.commons.lang3.StringUtils;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.*;

@Slf4j
public class IMinioClient extends MinioAsyncClient {

    private final IMinioProperties properties;

    public IMinioClient(IMinioProperties iMinioProperties, ThreadPoolExecutor minioDispatcherThreadPool) {
        super(

                MinioAsyncClient.builder()
                        .endpoint(iMinioProperties.getEndpoint())
                        .credentials(iMinioProperties.getAccessKey(), iMinioProperties.getSecretKey())
                        .httpClient(
                                new OkHttpClient.Builder()
                                        .connectTimeout(iMinioProperties.getConnect().getConnectTimeout().getSeconds(), TimeUnit.SECONDS)
                                        .readTimeout(iMinioProperties.getConnect().getReadTimeout().getSeconds(), TimeUnit.SECONDS)
                                        .writeTimeout(iMinioProperties.getConnect().getWriteTimeout().getSeconds(), TimeUnit.SECONDS)
                                        .connectionPool(
                                                new ConnectionPool(iMinioProperties.getRequest().getMaxRequestsPerHost(), iMinioProperties.getConnect().getReadTimeout().getSeconds(), TimeUnit.SECONDS)
                                        )
                                        .dispatcher(
                                                dispatcher(iMinioProperties, minioDispatcherThreadPool)
                                        )
                                        .build()
                        )
                        .build()
        );
        this.properties = iMinioProperties;
        try {
            CompletableFuture<Boolean> bucketExists = this.bucketExists(BucketExistsArgs.builder().bucket(iMinioProperties.getBucketName()).build());
            bucketExists.handle(
                    (result, ex) -> {
                        if (Objects.isNull(ex) && Boolean.FALSE.equals(result)) {
                            try {
                                CompletableFuture<Void> makeBucket = this.makeBucket(
                                        MakeBucketArgs.builder()
                                                .bucket(iMinioProperties.getBucketName())
                                                .build()
                                );
                                makeBucket.get();
                                log.info("Created bucket: {}", iMinioProperties.getBucketName());
                            } catch (InsufficientDataException | InternalException | InvalidKeyException | IOException |
                                     NoSuchAlgorithmException | XmlParserException | InterruptedException |
                                     ExecutionException e) {
                                throw new IFTPException("Failed to create bucket: " + iMinioProperties.getBucketName());
                            }
                        } else if (Objects.nonNull(ex)){
                            log.error("Connect minio failed, bucket: {}", iMinioProperties.getBucketName());
                        }
                        return result;
                    }
            );
        } catch (Exception e) {
            throw new IFTPException("Check bucket exception, bucket: " + iMinioProperties.getBucketName(), e);
        }

    }

    private static Dispatcher dispatcher(IMinioProperties iMinioProperties, ThreadPoolExecutor threadPool) {
        Dispatcher dispatcher = new Dispatcher(threadPool);
        dispatcher.setMaxRequests(iMinioProperties.getRequest().getMaxRequests());
        dispatcher.setMaxRequestsPerHost(iMinioProperties.getRequest().getMaxRequestsPerHost());
        return dispatcher;
    }

    public IMinioProperties properties() {
        return properties;
    }

    public synchronized String upload(String path, String contentType, InputStream inputStream, long filesize) {
        try {
            CommonUploadArgs args = CommonUploadArgs.builder().bucket(properties.getBucketName()).object(path).build();
            CompletableFuture<ObjectWriteResponse> objectWriteResponseCompletableFuture = this.putObject(
                    PutObjectArgs.builder()
                            .bucket(properties.getBucketName())
                            .object(path)
                            .stream(inputStream, filesize, -1)
                            .contentType(StringUtils.isNotBlank(contentType) ? String.format("%s; charset=utf-8", contentType) : "application/octet-stream; charset=utf-8")
                            .build()
            );

            return objectWriteResponseCompletableFuture.handle(
                    (response, exception) -> {
                        if (Objects.nonNull(exception)) {
                            log.error("Upload minio failed, path = {}", path, exception);
                        } else {
                            log.debug("Upload minio success. path = {}, md5 = {}", path, response.etag());
                            Boolean isUpload = retryableValidateCompleteMultipartUploadAfter(filesize, response, args);
                            if (Boolean.TRUE.equals(isUpload)) {
                                try {
                                    return this.getPresignedObjectUrl(
                                            GetPresignedObjectUrlArgs.builder()
                                                    .method(Method.GET)
                                                    .bucket(properties.getBucketName())
                                                    .object(response.object())
                                                    .expiry(Math.toIntExact(properties.getPreSignatureUrlExpireDays().toDays()), TimeUnit.DAYS)
                                                    .build()
                                    );
                                } catch (Exception e) {
                                    throw new IFTPException("Upload minio failed. path = " + path, e);
                                }
                            } else {
                                log.warn("Upload minio failed, path = {}", path);
                            }

                        }
                        return StringUtils.EMPTY;
                    }
            ).join();
        } catch (Exception e) {
            throw new IFTPException("Upload minio failed. path = " + path, e);
        }
    }

    private Boolean retryableValidateCompleteMultipartUploadAfter(long filesize, ObjectWriteResponse response, CommonUploadArgs args) {
        return Retryable.retryableCompletableFuture(properties.getConnect().getRetries(),
                    value -> Boolean.FALSE.equals(value.join()),
                () -> validateCompleteMultipartUploadAfter(args, response.etag(), filesize)
        );
    }


    public synchronized String multipartUpload(String path, InputStream inputStream, long filesize) {
        CommonUploadArgs args = CommonUploadArgs.builder().bucket(properties.getBucketName()).object(path).build();
        String uploadId = Retryable.retryableCompletableFuture(properties.getConnect().getRetries(),
                    value -> {
                        value.exceptionally(
                                exception -> {
                                    if (exception.getCause() instanceof TimeoutException) {
                                        log.warn("Get minio upload id timeout. file name = {}", args.object());
                                    } else {
                                        log.error("Apply upload id failed. file name = {}", args.object(), exception);
                                    }
                                    return StringUtils.EMPTY;
                                }
                        ).thenApply(
                                result -> {
                                    log.debug("UploadId -> {}", result);
                                    return result;
                                }
                        );
                        return StringUtils.isBlank(value.join());
                    },
                    () -> applyForUploadId(args)
        );

        try {
            if (StringUtils.isNotBlank(uploadId)) {
                byte[] buffer = new byte[properties.getBaseChunkSize()];
                List<Part> parts = new ArrayList<>();
                int number = 1;
                int bytesRead;

                while ((bytesRead = inputStream.read(buffer)) != -1) {
                    ByteArrayInputStream chunk = new ByteArrayInputStream(buffer, 0, bytesRead);
                    UploadPartResponse response = this.uploadPart(args, chunk, uploadId, number);

                    parts.add(new Part(number, response.etag()));
                    number++;
                }

                Boolean isCompleteBefore = this.validateCompleteMultipartUploadBefore(args, uploadId, number - 1);
                if (Boolean.TRUE.equals(isCompleteBefore)) {
                    ObjectWriteResponse response = this.completeMultipartUpload(args, uploadId, parts.toArray(new Part[0]));
                    if (Objects.nonNull(response)) {
                        Boolean isCompleteAfter = retryableValidateCompleteMultipartUploadAfter(filesize, response, args);
                        if (Boolean.TRUE.equals(isCompleteAfter)) {
                            GetPresignedObjectUrlArgs urlArgs = GetPresignedObjectUrlArgs.builder()
                                    .method(Method.GET)
                                    .bucket(properties.getBucketName())
                                    .object(path)
                                    .expiry(Math.toIntExact(properties.getPreSignatureUrlExpireDays().toDays()), TimeUnit.DAYS)
                                    .build();
                            return this.getFileUrl(urlArgs);
                        }
                    } else {
                        return StringUtils.EMPTY;
                    }
                }
            }
            return StringUtils.EMPTY;
        } catch (Exception e) {
            this.abortMultipartUpload(args, uploadId);
            throw new IFTPException(e);
        }
    }



    public void download(String minioPath, String downloadPath) {
        try {
            Path path = Path.of(downloadPath);
            if (Files.exists(path)) {
                Files.delete(path);
            }
            CompletableFuture<Void> downloadCompletableFuture = this.downloadObject(
                    DownloadObjectArgs.builder()
                            .bucket(properties.getBucketName())
                            .object(minioPath)
                            .filename(downloadPath)
                            .build()
            ).orTimeout(properties.getConnect().getReadTimeout().getSeconds(), TimeUnit.SECONDS);

            downloadCompletableFuture
                    .handle(
                            (result, exception) -> {
                                if (Objects.nonNull(exception)) {
                                    log.error("Download minio failed, path = {}", minioPath, exception);
                                } else {
                                    log.debug("Download minio success. path = {}, downloadPath = {}", minioPath, downloadPath);
                                }
                                return result;
                            }
                    )
                    .join();
        } catch (Exception e) {
            throw new IFTPException("Download minio failed. minio path = " + minioPath + ", download path = " + downloadPath, e);
        }

    }

    private interface RetryFunction<T> {

        boolean qualifier(CompletableFuture<T> value);

        CompletableFuture<T> retry();
    }

    private <T> T retryable(Integer retries, RetryFunction<T> function) {
        CompletableFuture<T> valueFuture;
        do {
            valueFuture = function.retry();
            retries--;
        } while (function.qualifier(valueFuture) && retries > 0);
        return valueFuture.join();
    }

    private CompletableFuture<String> applyForUploadId(CommonUploadArgs args) {
        try {
            return this.createMultipartUploadAsync(args.bucket(), args.region(), args.object(), args.headers(), args.extraQueryParams())
                    .orTimeout(
                            properties.getConnect().getReadTimeout().getSeconds(), TimeUnit.SECONDS
                    ).thenApply(
                            response -> response.result().uploadId()
                    );
        } catch (InsufficientDataException
                 | InternalException
                 | InvalidKeyException
                 | IOException
                 | NoSuchAlgorithmException
                 | XmlParserException e) {
            throw new IFTPException(e);
        }

    }


    private UploadPartResponse uploadPart(CommonUploadArgs args, ByteArrayInputStream data, String uploadId, Integer partNumber) {
        try {
            return this.uploadPartAsync(args.bucket(), args.region(), args.object(), data, data.available(), uploadId, partNumber, args.extraHeaders(), args.extraQueryParams())
                    .handle(
                            (response, exception) -> {
                                if (Objects.nonNull(exception)) {
                                    log.error("Upload part failed, file name = {}", args.object(), exception);
                                }
                                return response;
                            }
                    ).join();
        } catch (InsufficientDataException
                 | InternalException
                 | InvalidKeyException
                 | IOException
                 | NoSuchAlgorithmException
                 | XmlParserException e) {
            throw new IFTPException(e);
        }
    }


    private String preSignaturePartUrl(GetPresignedObjectUrlArgs args, String uploadId, Integer partNumber) {
        Multimap<String, String> queryParams = HashMultimap.create();
        if (args.extraQueryParams() != null) {
            queryParams.putAll(args.extraQueryParams());
        }
        queryParams.put("uploadId", uploadId);
        queryParams.put("partNumber", String.valueOf(partNumber));
        Multimap<String, String> extraQueryParams = Multimaps.unmodifiableMultimap(queryParams);
        GetPresignedObjectUrlArgs urlArgs = GetPresignedObjectUrlArgs.builder().method(Method.PUT).bucket(args.bucket()).object(args.object()).region(args.region()).expiry(args.expiry()).extraHeaders(args.extraHeaders()).versionId(args.versionId()).extraQueryParams(extraQueryParams).build();
        try {
            return this.getPresignedObjectUrl(urlArgs);
        } catch (ErrorResponseException
                 | InsufficientDataException
                 | InternalException
                 | InvalidKeyException
                 | InvalidResponseException
                 | IOException
                 | NoSuchAlgorithmException
                 | XmlParserException
                 | ServerException e) {
            throw new IFTPException(e);
        }
    }


    private ListPartsResponse listParts(CommonUploadArgs args, String uploadId) {
        try {
            return this.listPartsAsync(args.bucket(), args.region(), args.object(), ObjectWriteArgs.MAX_MULTIPART_COUNT, null, uploadId, args.extraHeaders(), args.extraQueryParams())
                    .handle(
                            (response, exception) -> {
                                if (Objects.nonNull(exception)) {
                                    log.error("List part failed, args = {}", args, exception);
                                }
                                return response;
                            }
                    )
                    .join();
        } catch (InsufficientDataException
                 | InternalException
                 | InvalidKeyException
                 | IOException
                 | NoSuchAlgorithmException
                 | XmlParserException e) {
            throw new IFTPException(e);
        }
    }


    private ObjectWriteResponse completeMultipartUpload(CommonUploadArgs args, String uploadId, Part[] parts) {
        try {
            return this.completeMultipartUploadAsync(args.bucket(), args.region(), args.object(), uploadId, parts, args.extraHeaders(), args.extraQueryParams())
                    .handle(
                            (response, exception) -> {
                                if (Objects.nonNull(exception)) {
                                    log.error("Complete multipart upload failed, file name = {}", args.object(), exception);
                                }
                                return response;
                            }
                    )
                    .join();
        } catch (InsufficientDataException
                 | InternalException
                 | InvalidKeyException
                 | IOException
                 | NoSuchAlgorithmException
                 | XmlParserException e) {
            throw new IFTPException(e);
        }
    }


    private Boolean validateCompleteMultipartUploadBefore(CommonUploadArgs args, String uploadId, int objectPartSize) {
        ListPartsResponse listPartsResponse = this.listParts(args, uploadId);
        Optional<List<Part>> partsOptional = Optional.ofNullable(listPartsResponse).map(ListPartsResponse::result).map(ListPartsResult::partList);
        if (partsOptional.isPresent()) {
            List<Part> parts = partsOptional.get();
            if (parts.size() == objectPartSize) {
                return Boolean.TRUE;
            } else if (parts.size() < objectPartSize) {
                return Boolean.FALSE;
            } else {
                throw new IFTPException("The number of shards exceeds the limit.");
            }
        } else {
            throw new IFTPException("The shard has not been uploaded yet.");
        }
    }


    private CompletableFuture<Boolean> validateCompleteMultipartUploadAfter(CommonUploadArgs args, String etag, long size) {
        try {
            return this.statObjectAsync(
                    StatObjectArgs.builder()
                            .bucket(args.bucket())
                            .region(args.region())
                            .object(args.object())
                            .matchETag(etag)
                            .extraHeaders(args.headers())
                            .extraQueryParams(args.extraQueryParams())
                            .build()
            ).orTimeout(
                    properties.getConnect().getReadTimeout().getSeconds(), TimeUnit.SECONDS
            ).handle(
                    (response, throwable) -> {
                        if (Objects.nonNull(throwable)) {
                            if (throwable instanceof TimeoutException) {
                                log.warn("Validate complete multipart upload after timeout. file name = {}", args.object());
                            } else {
                                log.error("Validate complete multipart upload after failed, file name = {}", args.object(), throwable);
                            }
                            return Boolean.FALSE;
                        }
                        if (Objects.isNull(response) || response.deleteMarker()) {
                            return Boolean.FALSE;
                        }
                        return size == response.size();
                    }
            );
        } catch (InsufficientDataException
                 | InternalException
                 | InvalidKeyException
                 | IOException
                 | NoSuchAlgorithmException
                 | XmlParserException e) {
            throw new IFTPException(e);
        }
    }

    private void abortMultipartUpload(CommonUploadArgs args, String uploadId) {
        try {
            this.abortMultipartUploadAsync(args.bucket(), args.region(), args.object(), uploadId, args.extraHeaders(), args.extraQueryParams())
                    .handle(
                            (response, exception) -> {
                                if (Objects.nonNull(exception)) {
                                    log.error("Abort multipart upload failed. file name = {}", args.object(), exception);
                                }
                                return response;
                            }
                    )
                    .join();
            log.error("Abort multipart upload complete. object = {}", args.object());
        } catch (InsufficientDataException
                 | InternalException
                 | InvalidKeyException
                 | NoSuchAlgorithmException
                 | XmlParserException
                 | IOException e) {
            throw new IFTPException(e);
        }
    }


    private String getFileUrl(GetPresignedObjectUrlArgs args) {
        try {
            return this.getPresignedObjectUrl(args);
        } catch (ErrorResponseException
                 | InsufficientDataException
                 | InternalException
                 | InvalidKeyException
                 | InvalidResponseException
                 | IOException
                 | NoSuchAlgorithmException
                 | XmlParserException
                 | ServerException e) {
            throw new IFTPException(e);
        }
    }

    /**
     * 生成预签名 URL 用于文件访问
     * @param objectName MinIO中的对象名称（文件路径）
     * @param expiry 过期时间（秒），默认使用配置中的天数
     * @return 预签名 URL
     */
    public String getPresignedUrl(String objectName, Integer expiry) {
        try {
            GetPresignedObjectUrlArgs.Builder builder = GetPresignedObjectUrlArgs.builder()
                    .method(Method.GET)
                    .bucket(properties.getBucketName())
                    .object(objectName);

            // 如果未指定过期时间，使用配置中的默认值
            if (expiry == null || expiry <= 0) {
                builder.expiry(Math.toIntExact(properties.getPreSignatureUrlExpireDays().toDays()), TimeUnit.DAYS);
            } else {
                builder.expiry(expiry, TimeUnit.SECONDS);
            }
            return this.getPresignedObjectUrl(builder.build());
        } catch (ErrorResponseException | InsufficientDataException | InternalException
                 | InvalidKeyException | InvalidResponseException | IOException
                 | NoSuchAlgorithmException | XmlParserException | ServerException e) {
            log.error("Failed to generate pre signed URL: {}", objectName);
        }
        return StringUtils.EMPTY;
    }

    /**
     * 生成预签名URL（使用默认过期时间）
     * @param objectName MinIO中的对象名称（文件路径）
     * @return 预签名 URL
     */
    public String getPresignedUrl(String objectName) {
        return getPresignedUrl(objectName, null);
    }
}
