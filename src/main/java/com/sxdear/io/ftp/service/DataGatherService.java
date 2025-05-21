package com.sxdear.io.ftp.service;

import com.sxdear.io.ftp.config.DataGatherProperties;
import com.sxdear.io.ftp.config.FtpClientProperties;
import com.sxdear.io.ftp.remote.DataGatherJobParam;
import lombok.Getter;
import lombok.Setter;

public interface DataGatherService {

    /**
     * 数据采集 web 端测试（仅用于开发测试）
     * @param dataGatherProperties 数据采集配置
     * @param ftpClientProperties FTP 连接参数
     * @param jobParam 采集任务参数
     */
    void dataGather(DataGatherProperties dataGatherProperties, FtpClientProperties ftpClientProperties, DataGatherJobParam jobParam);



    @Getter
    @Setter
    class GatherScheduleInfo {

        /**
         * 设备对象 ID
         */
        private Long deviceId;

        /**
         * 产品 ID
         */
        private Long productId;

        /**
         * 产品 gatherNode
         */
        private String productKey;

        /**
         * 设备 Key
         */
        private String deviceKey;

        /**
         * 采集模式
         */
        private Integer collectType;

        /**
         * 采集频率
         */
        private Long collectFrequency;

        /**
         * 时间单位，DAYS，HOURS，MINUTES，SECONDS
         */
        private String timeUnit;

        /**
         * cron表达式
         */
        private String cron;
    }
}
