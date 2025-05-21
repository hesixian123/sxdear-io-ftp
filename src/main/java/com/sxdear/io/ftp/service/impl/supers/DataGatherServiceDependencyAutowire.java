package com.sxdear.io.ftp.service.impl.supers;

import com.sxdear.io.ftp.config.IFTPProperties;
import com.sxdear.io.ftp.config.IMinioProperties;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.concurrent.ThreadPoolExecutor;

public class DataGatherServiceDependencyAutowire extends DataGatherServiceBuilder {


    protected IFTPProperties ftpCommonProperties;
    protected IMinioProperties iMinioProperties;
    protected ThreadPoolExecutor filePartThreadPool;
    protected ThreadPoolExecutor completableFutureThreadPool;

    protected StringRedisTemplate stringRedisTemplate;
    protected RedissonClient redissonClient;

    @Autowired
    public void setThreadPoolExecutor(
            @Qualifier(value = "filePartThreadPool") ThreadPoolExecutor filePartThreadPool,
            @Qualifier(value = "completableFutureThreadPool")ThreadPoolExecutor completableFutureThreadPool
    ) {
        this.filePartThreadPool = filePartThreadPool;
        this.completableFutureThreadPool = completableFutureThreadPool;
    }


    @Autowired
    public void setFtpCommonProperties(IFTPProperties ftpCommonProperties) {
        this.ftpCommonProperties = ftpCommonProperties;
    }

    @Autowired
    public void setRedissonClient(RedissonClient redissonClient) {
        this.redissonClient = redissonClient;
    }

    @Autowired
    public void setiMinioProperties(IMinioProperties iMinioProperties) {
        this.iMinioProperties = iMinioProperties;
    }

    @Autowired
    public void setStringRedisTemplate(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }

}
