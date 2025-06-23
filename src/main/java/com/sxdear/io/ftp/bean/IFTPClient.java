package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.config.FtpClientProperties;
import com.sxdear.io.ftp.enums.SystemType;
import com.sxdear.io.ftp.exceptions.IFTPException;
import com.sxdear.io.ftp.interceptors.FileInterceptor;
import com.sxdear.io.ftp.interceptors.FilterProperties;
import com.sxdear.io.ftp.utils.FileUtils;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.net.ftp.FTPClient;
import org.apache.commons.net.ftp.FTPFile;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
public class IFTPClient extends FTPClient {

    private final ThreadPoolExecutor filePartThreadPool;
    private final ThreadPoolExecutor completableFutureThreadPool;
    private final FtpClientProperties properties;
    private final Object globalLock = new Object();

    @Getter
    private SystemType hostType;

    public void setHostType() {
        try {
            this.hostType = SystemType.checkFTPSystemType(this.getSystemType());
        } catch (IOException e) {
            throw new IFTPException(e);
        }
    }

    public IFTPClient(FtpClientProperties properties, ThreadPoolExecutor filePartThreadPool, ThreadPoolExecutor completableFutureThreadPool) {
        this.properties = properties;
        this.filePartThreadPool = filePartThreadPool;
        this.completableFutureThreadPool = completableFutureThreadPool;
    }

    public List<FTPFile> getSpecifiedDirectoryFiles(String dir) {
        try {
            if (StringUtils.isNotBlank(dir)) {
                return Stream.of(this.listFiles(encodePath(dir))).collect(Collectors.toList());
            }
            return Collections.emptyList();
        } catch (IOException e) {
            throw new IFTPException("Get specified directory files exception. dir = " + dir, e);
        }
    }

    public List<FTPFile> filterSpecifiedFile(List<FTPFile> files, FilterProperties properties) {
        return CollectionUtils.isNotEmpty(files) ?
                files.stream().filter(file -> FileInterceptor.defaultFilter(file, properties)).collect(Collectors.toList()) :
                Collections.emptyList();
    }

    public List<FTPFile> filterSpecifiedFile(List<FTPFile> files, FilterProperties properties, FileInterceptor interceptor) {
        return CollectionUtils.isNotEmpty(files) ?
                files.stream().filter(file -> interceptor.filter(file, properties)).collect(Collectors.toList()) :
                Collections.emptyList();
    }

    public void changeRelativePath(String originDir, String targetDir) {
        try {
            boolean isChangeOrigin = this.changeWorkingDirectory(originDir);
            if (isChangeOrigin) {
                String[] dirs = targetDir.split(this.getHostType().getSeparator());
                for (String dir : dirs) {
                    if (StringUtils.isNotBlank(dir)) {
                        if (!this.changeWorkingDirectory(encodePath(dir))) {
                            if (this.makeDirectory(encodePath(dir))) {
                                this.changeWorkingDirectory(dir);
                            } else {
                                log.error("Directory create failed. dir = {}, cause = {}", dir, this.getReplyString());
                            }
                        }
                    }
                }
            } else {
                throw new IFTPException("Origin directory change failed. dir = " + originDir);
            }
        } catch (IOException e) {
            throw new IFTPException(e);
        }
    }

    public void changeAbsolutePath(String targetDir) {
        changeRelativePath(this.getHostType().getSeparator(), targetDir);
    }

    public CompletableFuture<Boolean> downloadFile(String downloadPath, OutputStream outputStream) {
        return CompletableFuture.supplyAsync(
                () -> {
                    try (BufferedOutputStream bufferedOutputStream = new BufferedOutputStream(outputStream)) {
                        try {
                            boolean isDownload = this.retrieveFile(encodePath(downloadPath), bufferedOutputStream);
                            if (isDownload) {
                                log.debug("Download file success. path = {}", downloadPath);
                            } else {
                                log.error("Download file failed. path = {}, code = {}, cause = {}", downloadPath, this.getReplyCode(), this.getReplyString());
                            }
                        } catch (IOException e) {
                            log.error("Download file network is busy. cause = {}", e.getMessage());
                        }
                    } catch (Exception e) {
                        throw new IFTPException("Download file exception.", e);
                    }
                    return Boolean.TRUE;
                }, completableFutureThreadPool
        );
    }

    public CompletableFuture<Boolean> downloadPartFile(FTPFile file, String downloadPath, BufferedOutputStream outputStream) {
        try {
            if (file.getSize() > 0) {
                return CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                log.debug("Downloading part file {}, length = {} ({}mb)", file.getName(), file.getSize(), FileUtils.bytesToMB(file.getSize()));
                                int chunkCount = Math.min(filePartThreadPool.getCorePoolSize(), properties.getCommonProperties().getPart().getBaseChunkCount());
                                Map<Long, Long> points = new ConcurrentHashMap<>();
                                long chunkSize = calculateChunkSize(file.getSize(), chunkCount);

                                for (int i = 0; i < chunkCount; i++) {
                                    final long startPoint = i * chunkSize;
                                    final long endPoint = Math.min((i + 1) * chunkSize - 1, file.getSize() - 1);
                                    if (startPoint <= endPoint) {
                                        points.put(startPoint, endPoint); // 写入缓存作为断点续传
                                    }
                                }
                                log.debug("points: {}", points);
                                return downloadChunk(downloadPath, outputStream, file, points, 0);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt(); // 恢复中断标志
                                throw new IFTPException("Download chunk interrupted.", e);
                            } catch (Exception e) {
                                throw new IFTPException("Download chunk exception.", e);
                            }

                        }, completableFutureThreadPool
                );
            } else {
                return this.downloadFile(downloadPath, outputStream);
            }
        } catch (Exception e) {
            throw new IFTPException(e);
        }
    }

    private Boolean downloadChunk(String downloadPath, BufferedOutputStream outputStream, FTPFile file, Map<Long, Long> points, int retry) throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(points.size());
        if (MapUtils.isNotEmpty(points)) {
            Map<Long, Long> failedPoint = new ConcurrentHashMap<>();
            for (Map.Entry<Long, Long> point : points.entrySet()) {
                filePartThreadPool.execute(
                        () -> {
                            try {
                                doDownloadChunk(downloadPath, outputStream, point.getKey(), point.getValue());
                            } catch (Exception e) {
                                log.warn("Part file download failed. cause: {}", e.getMessage());
                                failedPoint.put(point.getKey(), point.getValue());
                            } finally {
                                latch.countDown();
                            }
                        }
                );
            }

            latch.await();
            if (MapUtils.isNotEmpty(failedPoint)) {
                if (retry < properties.getCommonProperties().getPart().getRetryMaxCount()) {
                    points.clear();
                    points.putAll(failedPoint);
                    // 重试
                    retry++;
                    log.debug("Part file download retry.  download path = {}, retry count = {}", downloadPath, retry);
                    downloadChunk(downloadPath, outputStream, file, points, retry);
                } else {
                    return Boolean.FALSE;
                }
            } else {
                log.info("download finish {}", file.getName());
                return Boolean.TRUE;
            }
        }
        return Boolean.TRUE;
    }

    private void doDownloadChunk(String downloadPath, BufferedOutputStream outputStream, long startPoint, long endPoint) {
        IFTPClientContext.ftpClientPoolFunction(properties,
                client -> {
                    InputStream inputStream = client.retrieveFileStream(encodePath(downloadPath));
                    if (Objects.nonNull(inputStream)) {
                        log.debug("Download chunk. download path = {}, start point = {}, end point = {}", downloadPath, startPoint, endPoint);
                        byte[] buffer = new byte[properties.getCommonProperties().getBufferSize().intValue()];
                        int bytesRead;
                        long remaining = endPoint - startPoint + 1;
                        while (remaining > 0 && (bytesRead = inputStream.read(buffer, 0, (int) Math.min(buffer.length, remaining))) != -1) {
                            synchronized (globalLock) {
                                outputStream.write(buffer, 0, bytesRead);
                            }
                            remaining -= bytesRead;
                        }
                        outputStream.flush();
                        inputStream.close();
                        client.completePendingCommand();
                        log.debug("Download chunk finish. download path = {}, start point = {}, end point = {}", downloadPath, startPoint, endPoint);
                    } else {
                        log.warn("File inputStream is null. download path = {}, start point = {}, end point = {}", downloadPath, startPoint, endPoint);
                    }
                }
        );
    }

    private long calculateChunkSize(long fileSize, int chunkCount) {
        Long baseChunkSize = properties.getCommonProperties().getPart().getBaseChunkSize();
        long calculatedSize = (long) Math.ceil((double) fileSize / chunkCount);
        return Math.min(Math.max(calculatedSize, baseChunkSize), 10 * baseChunkSize);
    }

    public void uploadFile(String uploadPath, InputStream inputStream) {
        try (BufferedInputStream bufferedInputStream = new BufferedInputStream(inputStream)) {
            boolean isStore = this.storeFile(encodePath(uploadPath), bufferedInputStream);
            if (isStore) {
                log.debug("Upload file success. path = {}", uploadPath);
            } else {
                log.error("Upload file failed. path = {}, code = {}, cause = {}", uploadPath, this.getReplyCode(), this.getReplyString());
            }
        } catch (IOException e) {
            throw new IFTPException("Upload file exception.", e);
        }
    }

    public void moveFile(String sourcePath, String targetPath) {
        Boolean isRename = Retryable.retryable(2, Duration.ofSeconds(5), 1.5, Boolean.FALSE::equals,
                () -> {
                    try {
                        return this.doMove(sourcePath, targetPath);
                    } catch (IOException e) {
                        throw new IFTPException("Move file exception.", e);
                    }
                }
        );
        if (isRename) {
            log.debug("Move file success. source path = {}, target path = {}", sourcePath, targetPath);
        } else {
            log.error("Move file failed. source path = {}, target path = {}, code = {}, cause = {}", sourcePath, targetPath, this.getReplyCode(), this.getReplyString());
        }
    }

    private Boolean doMove(String sourcePath, String targetPath) throws IOException {
        boolean isRename = this.rename(encodePath(sourcePath), encodePath(targetPath));
        if (Boolean.FALSE.equals(isRename)) {
            if (Objects.equals(this.hostType, SystemType.WINDOWS) && this.listFiles(targetPath).length > 0) {
                this.deleteFile(targetPath);
            }
        }
        return isRename;
    }

    public void copyFile(String sourcePath, String targetPath) {
        try (ByteArrayOutputStream memory = new ByteArrayOutputStream()) {
            try (BufferedOutputStream bufferedOutputStream = new BufferedOutputStream(memory)) {
                boolean isDownload = this.retrieveFile(encodePath(sourcePath), bufferedOutputStream);
                if (isDownload) {
                    log.debug("Copy - download file success. path = {}", sourcePath);
                } else {
                    log.error("Copy - download file failed. path = {}, code = {}, cause = {}", sourcePath, this.getReplyCode(), this.getReplyString());
                }
            }

            try (BufferedInputStream bufferedInputStream = new BufferedInputStream(new ByteArrayInputStream(memory.toByteArray()))) {
                boolean isUpload = this.storeFile(encodePath(targetPath), bufferedInputStream);
                if (isUpload) {
                    log.debug("Copy - upload file success. path = {}", targetPath);
                } else {
                    log.error("Copy - upload file failed. path = {}, code = {}, cause = {}", targetPath, this.getReplyCode(), this.getReplyString());
                }
            }
        } catch (IOException e) {
            throw new IFTPException("Copy file exception.", e);
        }
    }

    public void copyFile(Path sourcePath, String targetPath) {
        try (BufferedInputStream bufferedInputStream = new BufferedInputStream(Files.newInputStream(sourcePath))) {
            boolean isUpload = this.storeFile(encodePath(targetPath), bufferedInputStream);
            if (isUpload) {
                log.debug("Copy - upload file success. path = {}", targetPath);
            } else {
                log.error("Copy - upload file failed. path = {}, code = {}, cause = {}", targetPath, this.getReplyCode(), this.getReplyString());
            }
        } catch (IOException e) {
            throw new IFTPException("Copy file exception.", e);
        }
    }


    private String encodePath(String filePath) {
        return new String(filePath.getBytes(StandardCharsets.UTF_8), StandardCharsets.ISO_8859_1);
    }

}
