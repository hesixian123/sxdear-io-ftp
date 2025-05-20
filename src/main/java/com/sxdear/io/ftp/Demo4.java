package com.sxdear.io.ftp;

import com.sxdear.io.ftp.bean.*;
import com.sxdear.io.ftp.domain.FtpClientProperties;
import io.minio.MinioClient;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.net.ftp.FTPFile;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.springframework.util.unit.DataSize;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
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

    private static final ExecutorService pool = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors() * 2);

    private static final AtomicInteger count = new AtomicInteger();

    private static final ScheduledExecutorService schedule = Executors.newScheduledThreadPool(1);

    public static void test() {

        GenericObjectPoolConfig<IFTPClient> poolConfig = new GenericObjectPoolConfig<>();
        poolConfig.setMaxIdle(5);                                        // 最大空闲连接数
        poolConfig.setMinIdle(0);                                        // 最小空闲连接数, 允许完全释放闲置连接
        poolConfig.setMaxTotal(16);                                       // 最大活跃连接数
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
        ftpClientProperties.setEncoding(StandardCharsets.UTF_8.name());
        ftpClientProperties.setMode(FtpClientProperties.Mode.PASV);

        for (int i = 0; i < 10; i++) {
            pool.execute(
                    () -> mock(ftpClientProperties, poolConfig)
            );
        }

        schedule.scheduleWithFixedDelay(
                () -> {
                    System.out.println(IFTPClientContext.monitor());
                }, 1, 5, TimeUnit.SECONDS
        );
    }

    private static void mock(FtpClientProperties ftpClientProperties, GenericObjectPoolConfig<IFTPClient> poolConfig) {
        IFTPClientContext.ftpClientPoolFunction(ftpClientProperties, poolConfig,
                parentClient -> {
                    try {
                        String path = "/home/2025/05/20/20250520";
                        List<FTPFile> files = parentClient.getSpecifiedDirectoryFiles(encodePath(path));
                        files.forEach(System.out::println);

                        for (FTPFile file : files) {
                            if (file.isFile()) {
                                JobInfo jobInfo = new JobInfo().ip(ftpClientProperties.getAddress())
                                        .port(ftpClientProperties.getPort())
                                        .downloadPath(encodePath(String.join("/", path, file.getName())))
                                        .uploadPath(encodePath(String.join("/", path, file.getName())))
                                        .file(file);
                                if (file.getSize() > DataSize.parse("3MB").toBytes()) {
                                    DataGatherManager.GatherPolicy.MAJOR.put(jobInfo);
                                } else {
                                    DataGatherManager.GatherPolicy.MINOR.put(jobInfo);
                                }
                            }
                        }
                        count.incrementAndGet();
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                }
        );
    }

    private static String encodePath(String filePath) {
        return new String(filePath.getBytes(StandardCharsets.UTF_8), StandardCharsets.ISO_8859_1);
    }
}
