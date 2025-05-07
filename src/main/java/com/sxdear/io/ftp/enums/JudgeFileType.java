package com.sxdear.io.ftp.enums;

import org.apache.commons.net.ftp.FTPFile;

public interface JudgeFileType {

    boolean judge(FTPFile file);
}
