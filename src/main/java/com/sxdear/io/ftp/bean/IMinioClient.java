package com.sxdear.io.ftp.bean;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.Multimap;
import com.google.common.collect.Multimaps;
import com.sxdear.io.ftp.exceptions.IFTPException;
import io.minio.*;
import io.minio.errors.*;
import io.minio.http.Method;
import io.minio.messages.ListPartsResult;
import io.minio.messages.Part;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.lang3.StringUtils;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
public class IMinioClient extends MinioAsyncClient {

    private final String bucket;

    public IMinioClient(String endpoint, String accessKey, String secretKey, String bucket) {
        super(
                MinioAsyncClient.builder().endpoint(endpoint).credentials(accessKey, secretKey).build()
        );
        try {
            CompletableFuture<Boolean> bucketExists = this.bucketExists(BucketExistsArgs.builder().bucket(bucket).build());
            if (Boolean.TRUE.equals(bucketExists.get())) {
                this.bucket = bucket;
            } else {
                throw new IFTPException("Bucket does not exist, bucket: " + bucket);
            }
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IFTPException("Check bucket exception, bucket: " + bucket, e);
        }

    }

    /**
     * 上传文件
     * @param path 上传路径
     * @param inputStream 文件输入流
     * @return 上传文件预签名 URL，默认 7 天有效
     */
    public String upload(String path, InputStream inputStream) {
        try {
            MessageDigest digest = MessageDigest.getInstance("MD5");
            DigestInputStream digestInputStream = new DigestInputStream(inputStream, digest);
            String contentType = Files.probeContentType(Path.of(path));
            CompletableFuture<ObjectWriteResponse> objectWriteResponseCompletableFuture = this.putObject(
                    PutObjectArgs.builder()
                            .bucket(bucket)
                            .object(path)
                            .stream(digestInputStream, digestInputStream.available(), -1)
                            .contentType(StringUtils.isNotBlank(contentType) ? String.format("%s; charset=utf-8", contentType) : "application/octet-stream; charset=utf-8")
                            .build()
            );

            return objectWriteResponseCompletableFuture.handle(
                    (response, exception) -> {
                        if (Objects.nonNull(exception)) {
                            log.error("Upload minio failed, path = {}", path, exception);
                        } else {
                            log.debug("Upload minio success. path = {}, md5 = {}", path, response.etag());
                            String md5Hex = Hex.encodeHexString(digest.digest()).toLowerCase();
                            String minioMd5 = response.etag();
                            if (!md5Hex.equals(minioMd5)) {
                                throw new IFTPException("File damage. Local md5 = " + md5Hex + ", MinIO md5=" + minioMd5);
                            }
                            try {
                                return this.getPresignedObjectUrl(
                                        GetPresignedObjectUrlArgs.builder()
                                                .method(Method.GET)
                                                .bucket(bucket)
                                                .object(response.object())
                                                .expiry(7, TimeUnit.DAYS)
                                                .build()
                                );
                            } catch (Exception e) {
                                throw new IFTPException("Upload minio failed. path = " + path, e);
                            }
                        }
                        return StringUtils.EMPTY;
                    }
            ).join();
        } catch (Exception e) {
            throw new IFTPException("Upload minio failed. path = " + path, e);
        }
    }


    /**
     * 分片上传
     * @param path 上传路径
     * @param inputStream 输入流
     * @return 预签名 URL，默认7天有效
     */
    public String multipartUpload(String path, InputStream inputStream) {
        CommonUploadArgs args = CommonUploadArgs.builder().bucket(bucket).object(path).build();
        String uploadId = this.applyForUploadId(args);
        log.debug("Upload id {}", uploadId);
        try {
            byte[] buffer = new byte[5 * 1024 * 1024];
            List<Part> parts = new ArrayList<>();
            int number = 1;
            int bytesRead;
            long totalSize = 0;

            while ((bytesRead = inputStream.read(buffer)) != -1) {
                ByteArrayInputStream chunk = new ByteArrayInputStream(buffer, 0, bytesRead);
                UploadPartResponse response = this.uploadPart(args, chunk, uploadId, number);

                parts.add(new Part(number, response.etag()));
                number++;
                totalSize += bytesRead;
            }

            Boolean isCompleteBefore = this.validateCompleteMultipartUploadBefore(args, uploadId, number - 1);
            if (Boolean.TRUE.equals(isCompleteBefore)) {
                ObjectWriteResponse response = this.completeMultipartUpload(args, uploadId, parts.toArray(new Part[0]));
                Boolean isCompleteAfter = this.validateCompleteMultipartUploadAfter(args, response.etag(), totalSize);
                if (Boolean.TRUE.equals(isCompleteAfter)) {
                    GetPresignedObjectUrlArgs urlArgs = GetPresignedObjectUrlArgs.builder()
                            .method(Method.GET)
                            .bucket(bucket)
                            .object(path)
                            .expiry(7, TimeUnit.DAYS)
                            .build();
                    return this.getFileUrl(urlArgs);
                }
            }
            return StringUtils.EMPTY;
        } catch (Exception e) {
            this.abortMultipartUpload(args, uploadId);
            throw new IFTPException(e);
        }
    }



    /**
     * 下载文件
     * @param minioPath minio 文件路径
     * @param downloadPath 下载文件存储路径
     */
    public void download(String minioPath, String downloadPath) {
        try {
            Path path = Path.of(downloadPath);
            if (Files.exists(path)) {
                Files.delete(path);
            }
            CompletableFuture<Void> downloadCompletableFuture = this.downloadObject(
                    DownloadObjectArgs.builder()
                            .bucket(bucket)
                            .object(minioPath)
                            .filename(downloadPath)
                            .build()
            );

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

    /**
     * 申请上传 ID
     * @param args 参数
     * @return 上传 ID
     */
    private String applyForUploadId(CommonUploadArgs args) {
        try {
            return this.createMultipartUploadAsync(args.bucket(), args.region(), args.object(), args.headers(), args.extraQueryParams())
                    .orTimeout(10, TimeUnit.SECONDS)
                    .handle(
                            (response, exception) -> {
                                if (Objects.nonNull(exception)) {
                                    if (exception instanceof TimeoutException) {
                                        log.warn("Upload timeout, bucket = {}, object = {}", args.bucket(), args.object());
                                    } else {
                                        log.error("Apply upload id failed, args = {}", args, exception);
                                    }
                                }
                                return response.result().uploadId();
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


    /**
     * 上传分片
     * @param args 参数
     * @param data 上传输入流
     * @param uploadId 上传 ID
     * @param partNumber 分片 ID
     * @return 上传分片响应
     */
    private UploadPartResponse uploadPart(CommonUploadArgs args, ByteArrayInputStream data, String uploadId, Integer partNumber) {
        try {
            return this.uploadPartAsync(args.bucket(), args.region(), args.object(), data, data.available(), uploadId, partNumber, args.extraHeaders(), args.extraQueryParams())
                    .handle(
                            (response, exception) -> {
                                if (Objects.nonNull(exception)) {
                                    log.error("Upload part failed, args = {}", args, exception);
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


    /**
     * 通过预签名 URL 直传
     * @param args 参数
     * @param uploadId 上传ID
     * @param partNumber 分片ID
     * @return 预签名 URL
     */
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


    /**
     * 查询指定对象上传分片列表
     * @param args 参数
     * @param uploadId 上传ID
     * @return 分片列表
     */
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


    /**
     * 合并分片
     * @param args 参数
     * @param uploadId 上传ID
     * @param parts 分片信息
     * @return 合并分片响应
     */
    private ObjectWriteResponse completeMultipartUpload(CommonUploadArgs args, String uploadId, Part[] parts) {
        try {
            return this.completeMultipartUploadAsync(args.bucket(), args.region(), args.object(), uploadId, parts, args.extraHeaders(), args.extraQueryParams())
                    .handle(
                            (response, exception) -> {
                                if (Objects.nonNull(exception)) {
                                    log.error("Complete multipart upload failed, args = {}", args, exception);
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


    /**
     * 合并分片前验证分片数量
     * @param args 参数
     * @param uploadId 上传ID
     * @param objectPartSize 分片数量
     * @return 验证是否成功
     */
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


    /**
     * 分片合并后验证对象完整性
     * @param args 参数
     * @param etag MD5 摘要
     * @param size 对象大小
     * @return 上传对象是否完整
     */
    private Boolean validateCompleteMultipartUploadAfter(CommonUploadArgs args, String etag, long size) {
        try {
            StatObjectResponse response = this.statObjectAsync(
                    StatObjectArgs.builder()
                            .bucket(args.bucket())
                            .region(args.region())
                            .object(args.object())
                            .matchETag(etag)
                            .extraHeaders(args.headers())
                            .extraQueryParams(args.extraQueryParams())
                            .build()
            ).join();
            if (Objects.isNull(response) || response.deleteMarker()) {
                return Boolean.FALSE;
            }
            return size == response.size();
        } catch (InsufficientDataException
                 | InternalException
                 | InvalidKeyException
                 | IOException
                 | NoSuchAlgorithmException
                 | XmlParserException e) {
            throw new IFTPException(e);
        }
    }

    /**
     * 终止分片上传
     * @param args 参数
     * @param uploadId 上传ID
     */
    private void abortMultipartUpload(CommonUploadArgs args, String uploadId) {
        try {
            this.abortMultipartUploadAsync(args.bucket(), args.region(), args.object(), uploadId, args.extraHeaders(), args.extraQueryParams())
                    .handle(
                            (response, exception) -> {
                                if (Objects.nonNull(exception)) {
                                    log.error("Abort multipart upload failed, args = {}", args, exception);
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


    /**
     * 获取文件链接地址
     * @param args 参数
     * @return 预签名 URL
     */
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
}
