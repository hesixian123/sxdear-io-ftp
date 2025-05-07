package com.sxdear.io.ftp.domain;

import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

import java.util.concurrent.TimeUnit;

/**
 * 数据采集配置
 */
@Getter
@Setter
@ToString
public class DataAcquisitionConfig {

    private Integer id;

    /**
     * 是否启用数据采集
     */
    private Boolean enabled;

    /**
     * 选择的 FTP 客户端连接
     */
    private Integer clientId;

    /**
     * 调度类型：普通模式（NORMAL）、专业模式（Professional）
     */
    private String scheduleType;

    /**
     * 调度表达式
     */
    private Frequency frequency;

    /**
     * 采集路径
     */
    private String path;

    /**
     * 文件名通配符
     */
    private String filenameRegex;

    /**
     * 重复文件处理策略
     */
    private String repetitionPolicy;

    /**
     * 采集后原文件处理策略
     */
    private String originFilePolicy;

    /**
     * 采集后原文件处理策略选择移动或拷贝的目录，默认当前目录下新建 back 目录
     */
    private String backFilePath;

    /**
     * 调度频率
     */
    public static class Frequency {

        /**
         * 普通模式时间
         */
        private Integer time;

        /**
         * 普通模式时间单位
         */
        private TimeUnit unit;

        /**
         * 专业模式 cron 表达式
         */
        private String cron;
    }


}
