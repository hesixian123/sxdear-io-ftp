package com.sxdear.io.ftp.bean;

import io.minio.PutObjectBaseArgs;

public class CommonUploadArgs extends PutObjectBaseArgs {

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder extends PutObjectBaseArgs.Builder<Builder, CommonUploadArgs> {

    }
}
