package com.sxdear.io.ftp.bean;

import io.minio.PutObjectBaseArgs;

/**
 * minio 上传通用参数
 */
public class CommonUploadArgs extends PutObjectBaseArgs {

    public static CommonUploadArgs.Builder builder() {
        return new CommonUploadArgs.Builder();
    }

    public static final class Builder extends PutObjectBaseArgs.Builder<Builder, CommonUploadArgs> {

    }
}
