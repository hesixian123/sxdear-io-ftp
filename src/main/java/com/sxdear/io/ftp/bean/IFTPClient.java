package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.domain.FtpClientProperties;
import com.sxdear.io.ftp.exceptions.IFTPException;
import com.sxdear.io.ftp.interceptors.FileInterceptor;
import com.sxdear.io.ftp.interceptors.FilterProperties;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.net.ftp.FTPClient;
import org.apache.commons.net.ftp.FTPFile;
import org.apache.commons.pool2.impl.GenericObjectPool;

import java.io.*;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
public class IFTPClient extends FTPClient {

    private final ThreadPoolExecutor threadPool;
    private final FtpClientProperties properties;
    private static final long baseSize = 1024 * 1024;

    public IFTPClient(FtpClientProperties properties, ThreadPoolExecutor threadPool) {
        this.properties = properties;
        this.threadPool = threadPool;
    }



    /**
     * 获取指定目录文件列表
     * @param dir 指定目录
     * @return {@link FTPFile} 列表
     */
    public List<FTPFile> getSpecifiedDirectoryFiles(String dir) {
        try {
            if (StringUtils.isNotBlank(dir)) {
                this.changeWorkingDirectory(dir);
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
    public List<FTPFile> filterSpecifiedFile(List<FTPFile> files, FilterProperties properties) {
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
    public List<FTPFile> filterSpecifiedFile(List<FTPFile> files, FilterProperties properties, FileInterceptor interceptor) {
        return CollectionUtils.isNotEmpty(files) ?
                files.stream().filter(file -> interceptor.filter(file, properties)).collect(Collectors.toList()) :
                Collections.emptyList();
    }

    /**
     * 创建并切换到相对路径，路径不包含通配符为可访问目录
     * @param originDir 起始路径，例如：/{ftp_user dir}/home
     * @param targetDir 目标目录，例如：/{yyyy-MM-dd}
     */
    public void changeRelativePath(String originDir, String targetDir) {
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
    public void changeAbsolutePath(String targetDir) {
        changeRelativePath("/", targetDir);
    }

    /**
     * 下载文件到输出流
     * @param downloadPath 下载路径
     * @param outputStream 输出流
     */
    public void downloadFile(String downloadPath, OutputStream outputStream) {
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
    }

    public void downloadPartFile(String downloadPath, BufferedOutputStream outputStream) {
        try {
            FTPFile file = this.mlistFile(downloadPath);

            CountDownLatch latch = new CountDownLatch(threadPool.getCorePoolSize());
            AtomicReference<Exception> errorRef = new AtomicReference<>();

            if (Objects.nonNull(file) && file.getSize() > 0) {
                long chunkSize = calculateChunkSize(file.getSize());
                List<Future<?>> futures = new ArrayList<>();
                for (int i = 0; i < threadPool.getCorePoolSize(); i++) {
                    final long startPoint = i * chunkSize;
                    final long endPoint = (i == threadPool.getCorePoolSize() - 1) ? file.getSize() - 1: (i + 1) * chunkSize - 1;
                    futures.add(
                            threadPool.submit(
                                    () -> {
                                        try {
                                            downloadChunk(downloadPath, outputStream, startPoint, endPoint);
                                        } catch (Exception e) {
                                            log.error("Download part file exception.", e);
                                            errorRef.compareAndSet(null, e);
                                        } finally {
                                            latch.countDown();
                                        }
                                    }
                            )
                    );
                }
            } else {
                for (int i = 0; i < threadPool.getCorePoolSize(); i++) {
                    latch.countDown();
                }
            }

            latch.await();

            if (errorRef.get() != null) {
                throw new IFTPException("分片下载失败", errorRef.get());
            }
            outputStream.flush();



        } catch (IOException e) {
            throw new RuntimeException(e);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    private void downloadChunk(String downloadPath, BufferedOutputStream outputStream, long startPoint, long endPoint) {
        GenericObjectPool<IFTPClient> ftpClientPoolFactory = IFTPClientContext.ftpClientPoolFactory(properties);
        try {
            IFTPClient iftpClient = ftpClientPoolFactory.borrowObject();
            try (InputStream inputStream = iftpClient.retrieveFileStream(downloadPath)){
                if (Objects.nonNull(inputStream)) {
                    byte[] buffer = new byte[1024 * 8];
                    int bytesRead;
                    long remaining = endPoint - startPoint +1;
                    while (remaining > 0 && (bytesRead = inputStream.read(buffer, 0, (int) Math.min(buffer.length, remaining))) != -1) {
                        synchronized (outputStream) {
                            outputStream.write(buffer, 0, bytesRead);
                        }
                        remaining -= bytesRead;
                    }
                }

                if (!iftpClient.completePendingCommand()) {
                    log.error("Download chunk failed. path = {}, cause = {}", downloadPath, iftpClient.getReplyString());
                }
            }

        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * 动态计算分片大小
     * @param fileSize 文件大小
     * @return 分片大小
     */
    private long calculateChunkSize(long fileSize) {
        return Math.min(Math.max(fileSize / threadPool.getCorePoolSize(), baseSize), 10 * baseSize);
    }

    /**
     * 从输入流上传文件到 ftp 服务
     * @param uploadPath 上传路径
     * @param inputStream 输入流
     */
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

    /**
     * 移动文件
     * @param sourcePath 文件原路径
     * @param targetPath 文件目标路径
     */
    public void moveFile(String sourcePath, String targetPath) {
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
    public void copyFile(String sourcePath, String targetPath) {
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

    public ExecutorService getThreadPool() {
        return threadPool;
    }
}
