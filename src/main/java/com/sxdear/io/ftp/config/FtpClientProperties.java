package com.sxdear.io.ftp.config;

import com.sxdear.io.ftp.enums.FTPClientConnectMode;
import com.sxdear.io.ftp.exceptions.IFTPClientException;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;

@Getter
@Setter
@ToString
@EqualsAndHashCode
public class FtpClientProperties {
    private Boolean enabled;
    private String address;
    private Integer port;
    private String username;
    private String password;
    private String encoding;
    private FTPClientConnectMode connectMode;
    private IFTPProperties commonProperties;
    public String getEncoding() {
        return StringUtils.isBlank(encoding) ? StandardCharsets.UTF_8.displayName() : validEncoding(encoding);
    }

    private String validEncoding(String encoding) {
        try {
            return Charset.forName(encoding).displayName();
        } catch (Exception e) {
            throw new IFTPClientException("不支持的编码格式：" + encoding);
        }
    }

    public FtpClientProperties copyTo(FtpClientProperties targetObject) {
        targetObject.address = this.address;
        targetObject.port = this.port;
        targetObject.username = this.username;
        targetObject.password = this.password;
        targetObject.encoding = this.encoding;
        targetObject.connectMode = this.connectMode;
        return targetObject;
    }
}
