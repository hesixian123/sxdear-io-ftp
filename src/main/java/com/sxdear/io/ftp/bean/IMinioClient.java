package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.exceptions.IFTPException;
import io.minio.*;
import io.minio.http.Method;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.lang3.StringUtils;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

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

//    public String upload(String path, InputStream inputStream, long size) {
//
//    }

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
}
