package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.config.SyncFileInfoGather;
import com.sxdear.io.ftp.constants.Constants;
import com.sxdear.io.ftp.exceptions.IFTPException;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.net.ftp.FTPFile;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

@Slf4j
public class DataGatherJob {

    private final IFTPClient ftpClient;

    private final IMinioClient minioClient;

    private final String gatherDevice;

    private final FTPFile file;

    public DataGatherJob(IFTPClient ftpClient, IMinioClient minioClient, FTPFile file, String gatherDevice) {
        this.ftpClient = ftpClient;
        this.minioClient = minioClient;
        this.file = file;
        this.gatherDevice = gatherDevice;
    }

    public SyncFileInfoGather minor(String ftpPath, String minioPath) {
        try (ByteArrayOutputStream memory = new ByteArrayOutputStream()){
            try(BufferedOutputStream bufferedOutputStream = new BufferedOutputStream(memory)) {
                log.debug("[{}] -> Downloading ftp minor file. file name = {}", gatherDevice, file.getName());
                CompletableFuture<Boolean> downloadResultFuture = ftpClient.downloadFile(ftpPath, bufferedOutputStream);
                boolean isAlreadyDownloaded = Boolean.TRUE.equals(downloadResultFuture.get());
                if (isAlreadyDownloaded) {
                    log.info("[{}] -> Download ftp minor file succeeded. file name = {}", gatherDevice, file.getName());
                } else {
                    log.warn("[{}] -> Download ftp minor file failed. file name = {}", gatherDevice, file.getName());
                    return new SyncFileInfoGather();
                }
            }
            try (BufferedInputStream bufferedInputStream = new BufferedInputStream(new ByteArrayInputStream(memory.toByteArray()))){
                log.debug("[{}] -> Uploading minio minor file. file name = {}", gatherDevice, file.getName());
                String contentType = Files.probeContentType(Path.of(minioPath));
                contentType = StringUtils.isBlank(contentType) ? "application/octet-stream" : contentType;
                String uploadMinioPath = minioClient.upload(minioPath, contentType, bufferedInputStream, file.getSize());
                if (StringUtils.isNotBlank(uploadMinioPath)) {
                    log.info("[{}] -> Upload minio minor file succeeded. file name = {}", gatherDevice, file.getName());
                    log.debug("[{}] -> Upload minio minor file succeeded. file name = {}, url = {}", gatherDevice, file.getName(), uploadMinioPath);
                } else {
                    log.warn("[{}] -> Upload minio minor file failed. file name = {}", gatherDevice, file.getName());
                }
                return new SyncFileInfoGather().contentType(contentType).minioUrl(uploadMinioPath);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IFTPException(e);
        } catch (IOException | ExecutionException e) {
            throw new IFTPException(e);
        }
    }

    public SyncFileInfoGather major(String ftpPath, String minioPath) {
        try {
            Path path = Path.of(Constants.LOCAL_TEMP_PATH.toString(), String.format("%s-%s", System.currentTimeMillis(), file.getName()));
            try (
                    OutputStream outputStream = Files.newOutputStream(path);
                    InputStream inputStream = Files.newInputStream(path);
            ){
                try(BufferedOutputStream bufferedOutputStream = new BufferedOutputStream(outputStream)) {
                    log.debug("[{}] -> Downloading ftp major file. file name = {}", gatherDevice, file.getName());
                    CompletableFuture<Boolean> downloadResultFuture = ftpClient.downloadPartFile(file, ftpPath, bufferedOutputStream);
                    boolean isAlreadyDownloaded = Boolean.TRUE.equals(downloadResultFuture.get());
                    if (isAlreadyDownloaded) {
                        log.info("[{}] -> Download ftp major file succeeded. file name = {}", gatherDevice, file.getName());
                    } else {
                        log.warn("[{}] -> Download ftp major file failed. file name = {}", gatherDevice, file.getName());
                        return new SyncFileInfoGather();
                    }
                }
                try (BufferedInputStream bufferedInputStream = new BufferedInputStream(inputStream)){
                    log.debug("[{}] -> Uploading minio major file. file name = {}", gatherDevice, file.getName());
                    String contentType = Files.probeContentType(Path.of(minioPath));
                    String uploadMinioPath = minioClient.multipartUpload(minioPath, bufferedInputStream, file.getSize());
                    if (StringUtils.isNotBlank(uploadMinioPath)) {
                        log.info("[{}] -> Upload minio major file succeeded. file name = {}", gatherDevice, file.getName());
                        log.debug("[{}] -> Upload minio major file succeeded. file name = {}, url = {}", gatherDevice, file.getName(), uploadMinioPath);
                    } else {
                        log.warn("[{}] -> Upload minio major file failed. file name = {}", gatherDevice, file.getName());
                    }
                    return new SyncFileInfoGather()
                            .contentType(StringUtils.isBlank(contentType) ? "application/octet-stream" : contentType)
                            .minioUrl(uploadMinioPath)
                            .tempPath(path);
                }
            }

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IFTPException(e);
        } catch (IOException | ExecutionException e) {
            throw new IFTPException(e);
        }
    }
}
