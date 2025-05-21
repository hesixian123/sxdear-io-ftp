package com.sxdear.io.ftp.remote;

import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

/**
 * 调度任务参数
 */
@Getter
@Setter
@ToString
public class DataGatherJobParam {
    private Long deviceId;
    private Long productId;
    private String productKey;
    private String deviceKey;
}
