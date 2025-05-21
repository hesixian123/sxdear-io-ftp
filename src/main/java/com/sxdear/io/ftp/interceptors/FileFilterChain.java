package com.sxdear.io.ftp.interceptors;

import org.apache.commons.net.ftp.FTPFile;

import java.util.Objects;

public class FileFilterChain {

    private FileInterceptor interceptor;

    private FileFilterChain next;

    public FileFilterChain addFilter(FileInterceptor interceptor) {
        this.interceptor = interceptor;
        this.next = new FileFilterChain();
        return this.next;
    }

    public boolean accept(FTPFile file, FilterProperties properties) {
        return Objects.nonNull(interceptor) ? interceptor.filter(file, properties) && next.accept(file, properties) : Boolean.TRUE;
    }
}
