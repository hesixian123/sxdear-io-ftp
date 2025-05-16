package com.sxdear.io.ftp;

import com.sxdear.io.ftp.bean.IFTPClient;
import com.sxdear.io.ftp.bean.IFTPClientContext;
import com.sxdear.io.ftp.domain.FtpClientProperties;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.net.ftp.FTPFile;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
public class Demo4 {

    private static final String IP = "43.139.38.23";
    private static final int PORT = 21;
    private static final String USERNAME = "hsx";
    private static final String PASSWORD = "123456Hsx.";

    private static final ExecutorService pool = Executors.newFixedThreadPool(8);

    private static final AtomicInteger count = new AtomicInteger();

    private static final ScheduledExecutorService schedule = Executors.newScheduledThreadPool(1);

    public static void test() throws Exception {

        GenericObjectPoolConfig<IFTPClient> poolConfig = new GenericObjectPoolConfig<>();
        poolConfig.setMaxIdle(5);                                        // 最大空闲连接数
        poolConfig.setMinIdle(0);                                        // 最小空闲连接数, 允许完全释放闲置连接
        poolConfig.setMaxTotal(2);                                       // 最大活跃连接数
        poolConfig.setTestOnBorrow(true);                                // 借用时是否验证
        poolConfig.setTestOnReturn(true);                                // 启用归还时验证
        poolConfig.setTestWhileIdle(true);                               // 空闲时是否验证对象
        poolConfig.setTimeBetweenEvictionRuns(Duration.ofSeconds(30));   // 空闲检测周期
        poolConfig.setMinEvictableIdleTime(Duration.ofSeconds(120));     // （硬性阈值）最小空闲销毁时间，超时连接会被回收
        poolConfig.setSoftMinEvictableIdleTime(Duration.ofSeconds(30));  // （软性阈值）最小空闲销毁时间‌，空闲时间超过此值但池中对象数 ≤ minIdle 时，‌不会强制销毁‌
        poolConfig.setMaxWait(Duration.ofSeconds(60));                   // 获取对象的最大等待时间
        poolConfig.setBlockWhenExhausted(true);                          // 池耗尽时是否阻塞

        FtpClientProperties ftpClientProperties = new FtpClientProperties();
        ftpClientProperties.setAddress(IP);
        ftpClientProperties.setPort(PORT);
        ftpClientProperties.setUsername(USERNAME);
        ftpClientProperties.setPassword(PASSWORD);
        ftpClientProperties.setEncoding(StandardCharsets.ISO_8859_1.name());
        ftpClientProperties.setMode(FtpClientProperties.Mode.PASV);

        for (int i = 0; i < 1000; i++) {
            pool.execute(
                    () -> mock(ftpClientProperties, poolConfig)
            );
        }

        schedule.scheduleWithFixedDelay(
                () -> {
                    System.out.println("------------" + count.get());
                    System.out.println(IFTPClientContext.monitor() + ", " + IFTPClientContext.count.get());
                }, 1, 5, TimeUnit.SECONDS
        );
    }

    private static void mock(FtpClientProperties ftpClientProperties, GenericObjectPoolConfig<IFTPClient> poolConfig) {
        IFTPClientContext.ftpClientPoolFunction(ftpClientProperties, poolConfig,
                parentClient -> {
                    try {
                        FTPFile[] parentFiles = parentClient.files();
                        log.debug("{} parentClient {}", Thread.currentThread().getName(), parentFiles.length);
                        count.incrementAndGet();
                    } catch (IOException e) {
                        log.error("{} parentClient -> ", Thread.currentThread().getName(), e);
                    }
                }
        );
    }
}
