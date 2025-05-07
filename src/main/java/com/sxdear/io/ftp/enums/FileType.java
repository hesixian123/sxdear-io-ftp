package com.sxdear.io.ftp.enums;

import org.apache.commons.net.ftp.FTPFile;

public enum FileType implements JudgeFileType {

    /**
     * 文件
     */
    FILE {
        @Override
        public boolean judge(FTPFile file) {
            return file.isFile();
        }
    },

    /**
     * 文件夹
     */
    DIRECTORY {
        @Override
        public boolean judge(FTPFile file) {
            return file.isDirectory();
        }
    }
}
