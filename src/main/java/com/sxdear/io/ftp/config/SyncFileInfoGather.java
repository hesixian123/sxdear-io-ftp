package com.sxdear.io.ftp.config;

import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

import java.nio.file.Path;

@Getter
@Setter
@ToString
public class SyncFileInfoGather {

    private Path tempPath;

    private String minioUrl;

    private String contentType;

    public SyncFileInfoGather tempPath(Path tempPath) {
        this.tempPath = tempPath;
        return this;
    }

    public SyncFileInfoGather minioUrl(String minioUrl) {
        this.minioUrl = minioUrl;
        return this;
    }

    public SyncFileInfoGather contentType(String contentType) {
        this.contentType = contentType;
        return this;
    }
}
