package com.sxdear.io.ftp.enums;

import org.apache.commons.net.ftp.FTPClient;

public enum FTPClientConnectMode implements ConnectMode {

    /**
     * 被动
     */
    PASV {
        @Override
        public void switching(FTPClient ftpClient) {
            ftpClient.enterLocalPassiveMode();
        }
    },

    /**
     * 主动
     */
    ACTV {
        @Override
        public void switching(FTPClient ftpClient) {
            ftpClient.enterLocalActiveMode();
        }
    };

}
