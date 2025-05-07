package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.exceptions.IFTPException;
import com.sxdear.io.ftp.interceptors.FileInterceptor;
import com.sxdear.io.ftp.interceptors.FilterProperties;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.net.ftp.FTPClient;
import org.apache.commons.net.ftp.FTPFile;

import java.io.*;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
public class IFTPClient extends FTPClient {

    private Charset pathEncoding = StandardCharsets.ISO_8859_1;

    public void setPathEncoding(Charset pathEncoding) {
        this.pathEncoding = pathEncoding;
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


    private String encodePath(String filePath) {
        return new String(filePath.getBytes(StandardCharsets.UTF_8), this.pathEncoding);
    }
}
