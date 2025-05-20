package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.exceptions.IFTPException;
import com.sxdear.io.ftp.utils.FileUtils;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.net.ftp.FTPFile;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;

@Slf4j
public class DataGatherJob {

    private final IFTPClient ftpClient;

    private final IMinioClient minioClient;

    private final Long flowId;

    private final FTPFile file;

    public DataGatherJob(IFTPClient ftpClient, IMinioClient minioClient, FTPFile file, Long flowId) {
        this.ftpClient = ftpClient;
        this.minioClient = minioClient;
        this.file = file;
        this.flowId = flowId;
    }

    /**
     * 小文件采集
     * @param ftpPath FTP 采集路径
     * @param minioPath Minio 同步路径
     */
    public void minor(String ftpPath, String minioPath) {
        try (ByteArrayOutputStream memory = new ByteArrayOutputStream()){
            try(BufferedOutputStream bufferedOutputStream = new BufferedOutputStream(memory)) {
                log.debug("[{}] -> Downloading ftp minor file. file path = {}, size = {} ({}mb)", flowId, ftpPath, file.getSize(), FileUtils.bytesToMB(file.getSize()));
                CompletableFuture<Boolean> future = ftpClient.downloadFile(ftpPath, bufferedOutputStream);
                log.debug("[{}] -> Download ftp minor file. result = {}", flowId, future.get());
            }
            try (BufferedInputStream bufferedInputStream = new BufferedInputStream(new ByteArrayInputStream(memory.toByteArray()))){
                log.debug("[{}] -> Uploading minio minor file. file path = {}, size = {} ({}mb)", flowId, ftpPath, file.getSize(), FileUtils.bytesToMB(file.getSize()));
                String uploadMinioPath = minioClient.multipartUpload(minioPath, bufferedInputStream);
                log.debug("[{}] -> Upload minio minor file. url = {}", flowId, uploadMinioPath);
            }
        } catch (Exception e) {
            throw new IFTPException(e);
        }
    }

    /**
     * 大文件采集
     * @param ftpPath FTP 采集路径
     * @param tempPath 系统临时路径
     * @param minioPath Minio 同步路径
     */
    public void major( String ftpPath, String minioPath) {
        Path path = Path.of(System.getProperty("java.io.tmpdir"), String.format("%s-%s", flowId, file.getName()));
        try {
            try(BufferedOutputStream bufferedOutputStream = new BufferedOutputStream(Files.newOutputStream(path))) {
                log.debug("[{}] -> Downloading ftp major file. file path = {}, size = {} ({}mb)", flowId, ftpPath, file.getSize(), FileUtils.bytesToMB(file.getSize()));
                CompletableFuture<Boolean> future = ftpClient.downloadPartFile(file, ftpPath, bufferedOutputStream);
                log.debug("[{}] -> Download ftp major file. result = {}", flowId, future.get());
            }
            try (BufferedInputStream bufferedInputStream = new BufferedInputStream(Files.newInputStream(path))){
                log.debug("[{}] -> Uploading minio major file. file path = {}, size = {} ({}mb)", flowId, ftpPath, file.getSize(), FileUtils.bytesToMB(file.getSize()));
                String uploadMinioPath = minioClient.multipartUpload(minioPath, bufferedInputStream);
                log.debug("[{}] -> Upload minio major file. url = {}", flowId, uploadMinioPath);
            }
        } catch (Exception e) {
            throw new IFTPException(e);
        } finally {
            try {
                Files.delete(path);
                log.debug("[{}] -> Remove temp file. file name = {}", flowId, path);
            } catch (IOException e) {
                log.warn("[{}] -> Temp  file does not exist or is occupied. file name = {}", flowId, path);
            }
        }
    }
}
