package com.sxdear.io.ftp.exceptions;

import lombok.Getter;

@Getter
public class IFTPException extends RuntimeException {

    public IFTPException(Throwable cause) {
        super(cause);
    }

    public IFTPException(String message) {
        super(message);
    }

    public IFTPException(String message, Throwable cause) {
        super(message, cause);
    }
}
