package com.sxdear.io.ftp.config;

import com.sxdear.io.ftp.constants.Constants;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import java.util.Objects;

@Setter
@Configuration
@ConfigurationProperties(prefix = "data.gather.monitor")
public class DataGatherMonitorProperties {

    public Boolean enabled;

    public Boolean getEnabled() {
        return Objects.isNull(enabled) ? Constants.DEFAULT_MONITOR_ENABLE : enabled;
    }
}
