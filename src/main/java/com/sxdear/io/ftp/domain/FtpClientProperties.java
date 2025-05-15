package com.sxdear.io.ftp.domain;

import com.sxdear.io.ftp.bean.IFTPClient;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.StandardCharsets;

/**
 * FTP 客户端连接配置
 */
@Getter
@Setter
@ToString
@EqualsAndHashCode
public class FtpClientProperties {

    private Integer id;

    /**
     * 连接名称
     */
    private String clientName;

    /**
     * 分组标签，类似于关键字搜索
     */
    private Label labelId;

    /**
     * 连接地址，IP 或域名
     */
    private String address;

    /**
     * 端口号，通常为 21
     */
    private Integer port;

    /**
     * 用户名
     */
    private String username;

    /**
     * 密码，需要加密
     */
    private String password;

    /**
     * 连接编码，通常为 UTF-8
     */
    private String encoding;

    /**
     * 连接模式，主动模式（ACTV）、被动模式（默认，PASV）
     */
    private Mode mode;

    public static class Label {

        /**
         * 标签ID
         */
        private Integer id;

        /**
         * 标签名称
         */
        private String name;
    }

    public String getEncoding() {
        return StringUtils.isBlank(encoding) ? StandardCharsets.ISO_8859_1.displayName() : encoding;
    }

    public interface SetMode {

        void setMode(IFTPClient client);
    }

    public enum Mode implements SetMode {

        ACTV {
            @Override
            public void setMode(IFTPClient client) {
                client.enterLocalActiveMode();
            }
        },

        PASV {
            @Override
            public void setMode(IFTPClient client) {
                client.enterLocalPassiveMode();
            }
        }
    }

    public FtpClientProperties copyTo(FtpClientProperties targetObject) {
        targetObject.id = this.id;
        targetObject.clientName = this.clientName;
        targetObject.labelId = this.labelId;
        targetObject.address = this.address;
        targetObject.port = this.port;
        targetObject.username = this.username;
        targetObject.password = this.password;
        targetObject.encoding = this.encoding;
        targetObject.mode = this.mode;
        return targetObject;
    }
}
