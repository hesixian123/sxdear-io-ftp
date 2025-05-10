package com.sxdear.io.ftp.bean;

import lombok.Getter;
import lombok.Setter;
import org.apache.commons.net.ftp.FTPFile;

/**
 * 采集文件任务信息
 */
@Getter
@Setter
public class JobInfo {

    /**
     * 下载 ftp IP
     */
    private String ip;

    /**
     * 下载 ftp 端口
     */
    private Integer port;

    /**
     * 下载路径
     */
    private String downloadPath;

    /**
     * 上传路径
     */
    private String uploadPath;

    /**
     * 上传文件
     */
    private FTPFile file;

    public JobInfo ip(String ip) {
        this.ip = ip;
        return this;
    }

    public JobInfo port(Integer port) {
        this.port = port;
        return this;
    }

    public JobInfo downloadPath(String downloadPath) {
        this.downloadPath = downloadPath;
        return this;
    }

    public JobInfo uploadPath(String uploadPath) {
        this.uploadPath = uploadPath;
        return this;
    }

    public JobInfo file(FTPFile file) {
        this.file = file;
        return this;
    }
}
