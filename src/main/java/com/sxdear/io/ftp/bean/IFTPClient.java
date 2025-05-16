package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.domain.FtpClientProperties;
import com.sxdear.io.ftp.exceptions.IFTPException;
import com.sxdear.io.ftp.interceptors.FileInterceptor;
import com.sxdear.io.ftp.interceptors.FilterProperties;
import com.sxdear.io.ftp.utils.FileUtils;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.net.ftp.FTPClient;
import org.apache.commons.net.ftp.FTPFile;

import java.io.*;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
public class IFTPClient extends FTPClient {

    /**
     * 文件块处理线程池
     */
    private final ThreadPoolExecutor filePartThreadPool;

    /**
     * CompletableFuture 线程池
     */
    private final ThreadPoolExecutor completableFutureThreadPool;

    /**
     * FTP 连接参数
     */
    private final FtpClientProperties properties;

    /**
     * 文件块基础大小
     */
    private static final long BASE_CHUNK_LENGTH = 1024 * 1024;

    /**
     * 文件块基础个数
     */
    private static final long BASE_CHUNK_COUNT = 3;

    /**
     * 分块下载失败最大重试次数
     */
    private static final long RETRY_MAX = 5;

    /**
     * 全局锁
     */
    private final Object globalLock = new Object();

    public IFTPClient(FtpClientProperties properties, ThreadPoolExecutor filePartThreadPool, ThreadPoolExecutor completableFutureThreadPool) {
        this.properties = properties;
        this.filePartThreadPool = filePartThreadPool;
        this.completableFutureThreadPool = completableFutureThreadPool;
    }

    public synchronized FTPFile[] files() throws IOException {
        return this.listFiles();
    }

    /**
     * 获取指定目录文件列表
     * @param dir 指定目录
     * @return {@link FTPFile} 列表
     */
    public synchronized List<FTPFile> getSpecifiedDirectoryFiles(String dir) {
        try {
            if (StringUtils.isNotBlank(dir)) {
                Path path = Path.of(dir);
                if (Files.isDirectory(path)) {
                    this.changeWorkingDirectory(encodePath(FileUtils.pathToLinux(path)));
                } else {
                    this.changeWorkingDirectory(encodePath(FileUtils.pathToLinux(path.getParent())));
                }


                return Stream.of(this.listFiles()).collect(Collectors.toList());
            }
            return Collections.emptyList();
        } catch (IOException e) {
            throw new IFTPException("Get specified directory files exception. dir = " + dir, e);
        }
    }

    /**
     * 默认拦截器过滤指定文件
     * @param files {@link FTPFile} 列表
     * @param properties 过滤配置
     * @return 过滤后的 {@link FTPFile} 列表
     */
    public synchronized List<FTPFile> filterSpecifiedFile(List<FTPFile> files, FilterProperties properties) {
        return CollectionUtils.isNotEmpty(files) ?
                files.stream().filter(file -> FileInterceptor.defaultFilter(file, properties)).collect(Collectors.toList()) :
                Collections.emptyList();
    }

    /**
     * 自定义拦截器过滤指定文件
     * @param files {@link FTPFile} 列表
     * @param properties 过滤配置
     * @param interceptor 拦截器
     * @return 过滤后的 {@link FTPFile} 列表
     */
    public synchronized List<FTPFile> filterSpecifiedFile(List<FTPFile> files, FilterProperties properties, FileInterceptor interceptor) {
        return CollectionUtils.isNotEmpty(files) ?
                files.stream().filter(file -> interceptor.filter(file, properties)).collect(Collectors.toList()) :
                Collections.emptyList();
    }

    /**
     * 创建并切换到相对路径，路径不包含通配符为可访问目录
     * @param originDir 起始路径，例如：/{ftp_user dir}/home
     * @param targetDir 目标目录，例如：/{yyyy-MM-dd}
     */
    public synchronized void changeRelativePath(String originDir, String targetDir) {
        try {
            boolean isChangeOrigin = this.changeWorkingDirectory(originDir);
            if (isChangeOrigin) {
                String[] dirs = targetDir.split("/");
                for (String dir : dirs) {
                    if (StringUtils.isNotBlank(dir)) {
                        if (!this.changeWorkingDirectory(dir)) {
                            if (this.makeDirectory(dir)) {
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
            throw new RuntimeException(e);
        }
    }


    /**
     * 创建并切换到绝对路径，路径不包含通配符为可访问目录
     * @param targetDir 目标目录，例如：/{ftp_user dir}/home//{yyyy-MM-dd}
     */
    public synchronized void changeAbsolutePath(String targetDir) {
        changeRelativePath("/", targetDir);
    }

    /**
     * 下载文件到输出流
     * @param downloadPath 下载路径
     * @param outputStream 输出流
     */
    public synchronized CompletableFuture<Boolean> downloadFile(String downloadPath, OutputStream outputStream) {
        log.debug("Downloading file. path = {}", downloadPath);
        return CompletableFuture.supplyAsync(
                () -> {
                    try (BufferedOutputStream bufferedOutputStream = new BufferedOutputStream(outputStream)){
                        boolean isDownload = this.retrieveFile(encodePath(downloadPath), bufferedOutputStream);
                        if (isDownload) {
                            log.debug("Download file success. path = {}", downloadPath);
                        } else {
                            log.error("Download file failed. path = {}, code = {}, cause = {}", downloadPath, this.getReplyCode(), this.getReplyString());
                        }
                    } catch (IOException e) {
                        throw new IFTPException("Download file exception.", e);
                    }
                    return Boolean.TRUE;
                }, completableFutureThreadPool
        );
    }

    private FTPFile getFile(String downloadPath) {
        List<FTPFile> files = this.getSpecifiedDirectoryFiles(downloadPath);
        String filename = Path.of(downloadPath).getFileName().toString();
        return files.stream().filter(file -> StringUtils.equals(file.getName(), filename)).findAny().orElse(null);
    }

    public synchronized CompletableFuture<Boolean> downloadPartFile(String downloadPath, BufferedOutputStream outputStream) {
        try {
            FTPFile file = this.getFile(downloadPath);
            if (Objects.nonNull(file)) {
                if (file.getSize() > 0) {
                    return CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    log.info("Downloading part file {}, length = {} ({}mb)", file.getName(), file.getSize(), FileUtils.bytesToMB(file.getSize()));
                                    int chunkCount = (int) Math.min(filePartThreadPool.getCorePoolSize(), BASE_CHUNK_COUNT);
                                    Map<Long, Long> points = new ConcurrentHashMap<>();
                                    long chunkSize = calculateChunkSize(file.getSize(), chunkCount);

                                    for (int i = 0; i < chunkCount; i++) {
                                        final long startPoint = i * chunkSize;
                                        final long endPoint = (i == chunkCount - 1) ? file.getSize() - 1: (i + 1) * chunkSize - 1;
                                        points.put(startPoint, endPoint); // 写入缓存作为断点续传
                                    }
                                    return downloadChunk(downloadPath, outputStream, file, points, 0);
                                } catch (Exception e) {
                                    throw new IFTPException(e);
                                }
                            }, completableFutureThreadPool
                    );
                } else {
                    return this.downloadFile(downloadPath, outputStream);
                }
            } else {
                log.warn("File is null. path = {}", downloadPath);
                return CompletableFuture.completedFuture(Boolean.TRUE);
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
                if (retry < RETRY_MAX) {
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
                    try (InputStream inputStream = client.retrieveFileStream(encodePath(downloadPath))){
                        if (Objects.nonNull(inputStream)) {
                            log.debug("Download chunk. download path = {}, start point = {}, end point = {}", downloadPath, startPoint, endPoint);
                            byte[] buffer = new byte[1024 * 64];
                            int bytesRead;
                            long remaining = endPoint - startPoint +1;
                            while (remaining > 0 && (bytesRead = inputStream.read(buffer, 0, (int) Math.min(buffer.length, remaining))) != -1) {
                                synchronized (globalLock) {
                                    outputStream.write(buffer, 0, bytesRead);
                                }
                                remaining -= bytesRead;
                            }
                            log.debug("Download chunk finish. download path = {}, start point = {}, end point = {}", downloadPath, startPoint, endPoint);
                        } else {
                            log.warn("File inputStream is null. download path = {}, start point = {}, end point = {}", downloadPath, startPoint, endPoint);
                        }
                    }
                }
        );
    }


    /**
     * 从输入流上传文件到 ftp 服务
     * @param uploadPath 上传路径
     * @param inputStream 输入流
     */
    public synchronized void uploadFile(String uploadPath, InputStream inputStream) {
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

    /**
     * 移动文件
     * @param sourcePath 文件原路径
     * @param targetPath 文件目标路径
     */
    public synchronized void moveFile(String sourcePath, String targetPath) {
        try {
            boolean isRename = this.rename(encodePath(sourcePath), encodePath(targetPath));
            if (isRename) {
                log.debug("Move file success. source path = {}, target path = {}", sourcePath, targetPath);
            } else {
                log.error("Move file failed. source path = {}, target path = {}, code = {}, cause = {}", sourcePath, targetPath, this.getReplyCode(), this.getReplyString());
            }
        } catch (IOException e) {
            throw new IFTPException("Move file exception.", e);
        }
    }

    /**
     * 拷贝文件
     * @param sourcePath 文件原路径
     * @param targetPath 文件目标路径
     */
    public synchronized void copyFile(String sourcePath, String targetPath) {
        try (ByteArrayOutputStream memory = new ByteArrayOutputStream()){
            try (BufferedOutputStream bufferedOutputStream = new BufferedOutputStream(memory)){
                boolean isDownload = this.retrieveFile(encodePath(sourcePath), bufferedOutputStream);
                if (isDownload) {
                    log.debug("Copy - download file success. path = {}", sourcePath);
                } else {
                    log.error("Copy - download file failed. path = {}, code = {}, cause = {}", sourcePath, this.getReplyCode(), this.getReplyString());
                }
            }

            try (BufferedInputStream bufferedInputStream = new BufferedInputStream(new ByteArrayInputStream(memory.toByteArray()))){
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


    /**
     * 路径编码
     * @param filePath 文件路径
     * @return 编码后路径
     */
    private String encodePath(String filePath) {
        return new String(filePath.getBytes(StandardCharsets.UTF_8), Charset.forName(properties.getEncoding()));
    }


    /**
     * 动态计算分片大小
     * @param fileSize 文件大小
     * @return 分片大小
     */
    private long calculateChunkSize(long fileSize, int chunkCount) {
        return Math.min(Math.max(fileSize / chunkCount, BASE_CHUNK_LENGTH), 10 * BASE_CHUNK_LENGTH);
    }
}
