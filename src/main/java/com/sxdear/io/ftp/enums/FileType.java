package com.sxdear.io.ftp.enums;

import org.apache.commons.net.ftp.FTPFile;

public enum FileType implements JudgeFileType {
    FILE {
        @Override
        public boolean judge(FTPFile file) {
            return file.isFile();
        }
    },
    DIRECTORY {
        @Override
        public boolean judge(FTPFile file) {
            return file.isDirectory();
        }
    }
}
