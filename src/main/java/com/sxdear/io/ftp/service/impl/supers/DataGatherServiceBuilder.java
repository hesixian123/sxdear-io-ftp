package com.sxdear.io.ftp.service.impl.supers;

import com.sxdear.io.ftp.config.FtpClientProperties;
import com.sxdear.io.ftp.config.IMinioProperties;
import com.sxdear.io.ftp.config.JobInfo;
import org.apache.commons.net.ftp.FTPFile;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.concurrent.CompletableFuture;

public class DataGatherServiceBuilder {

    protected IMinioProperties minioProperties;

    @Autowired
    public void setMinioProperties(IMinioProperties minioProperties) {
        this.minioProperties = minioProperties;
    }


    protected JobInfo buildJobInfo(FtpClientProperties ftpClientProperties, String downloadPath, String uploadPath, FTPFile file, String gatherDevice) {
        return new JobInfo()
                .address(ftpClientProperties.getAddress())
                .port(ftpClientProperties.getPort())
                .downloadPath(downloadPath)
                .uploadPath(uploadPath)
                .file(file)
                .gatherDevice(gatherDevice)
                .future(new CompletableFuture<>());
    }
}
