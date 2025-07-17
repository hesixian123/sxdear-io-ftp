package com.sxdear.io.ftp.config;

import lombok.Getter;
import lombok.Setter;
import org.apache.commons.net.ftp.FTPFile;

import java.util.concurrent.CompletableFuture;

@Getter
@Setter
public class JobInfo {

    private String address;
    private Integer port;
    private String downloadPath;
    private String uploadPath;
    private FTPFile file;
    private String gatherDevice;
    private Long period;

    CompletableFuture<SyncFileInfoGather> future;

    public JobInfo address(String address) {
        this.address = address;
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

    public JobInfo gatherDevice(String gatherDevice) {
        this.gatherDevice = gatherDevice;
        return this;
    }

    public JobInfo period(Long period) {
        this.period = period;
        return this;
    }

    public JobInfo future(CompletableFuture<SyncFileInfoGather> future) {
        this.future = future;
        return this;
    }
}
