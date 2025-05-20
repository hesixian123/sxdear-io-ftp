package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.domain.FtpClientProperties;
import com.sxdear.io.ftp.exceptions.IFTPException;
import io.netty.util.concurrent.DefaultThreadFactory;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.BeansException;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.lang.NonNull;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.*;

@Slf4j
@Component
public class DataGatherManager implements ApplicationRunner, ApplicationContextAware {

    private static ApplicationContext applicationContext;

    /**
     * 死信队列
     */
    protected static final ArrayBlockingQueue<JobInfo> deadLetterQueue = new ArrayBlockingQueue<>(128);

    /**
     * 小文件队列
     */
    private static final ThreadPoolExecutor minorFileGatherThreadPool = new ThreadPoolExecutor(Runtime.getRuntime().availableProcessors() / 2,
            Runtime.getRuntime().availableProcessors() / 2,
            30, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(2048),
            new DefaultThreadFactory("minor-gather-thread"),
            new ThreadPoolExecutor.DiscardOldestPolicy()
    );

    /**
     * 大文件队列
     */
    private static final ThreadPoolExecutor majorFileGatherThreadPool = new ThreadPoolExecutor(2,
            2,
            30, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(2048),
            new DefaultThreadFactory("major-gather-thread"),
            new ThreadPoolExecutor.DiscardOldestPolicy()
    );

    private FtpClientProperties mockProperties() {
        FtpClientProperties ftpClientProperties = new FtpClientProperties();
        ftpClientProperties.setAddress("43.139.38.23");
        ftpClientProperties.setPort(21);
        ftpClientProperties.setUsername("hsx");
        ftpClientProperties.setPassword("123456Hsx.");
        ftpClientProperties.setEncoding(StandardCharsets.UTF_8.name());
        ftpClientProperties.setMode(FtpClientProperties.Mode.PASV);
        return ftpClientProperties;
    }

    private IMinioClient mockMinioClient() {
        return new IMinioClient("http://43.139.38.23:9000", "SQ0NBWr2wDNkwnP79C4u", "0Dvh69zjkRAkXePifb14Vb6ir2SK21oSVDfB2SaF", "hsx-minio");
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        new Thread(
                () -> {
                    while (true) {
                        try {
                            JobInfo jobInfo = deadLetterQueue.take();
                            if (jobInfo.getFile().getSize() > 10 * 1024 * 1024) {
                                doMajorFileGather(jobInfo);
                            } else {
                                doMinorFileGather(jobInfo);
                            }
                        } catch (InterruptedException e) {
                            throw new RuntimeException(e);
                        } finally {
                            try {
                                Thread.sleep(1);
                            } catch (InterruptedException e) {
                                throw new RuntimeException(e);
                            }
                        }
                    }
                }
        ).start();
    }

    private void doMajorFileGather(JobInfo jobInfo) throws InterruptedException {
        try {
            IFTPClientContext.ftpClientPoolFunction(mockProperties(),
                    ftpClient -> {
                        log.debug("doMajorFileGather -> {}", jobInfo.getFile().getName());
                        DataGatherJob dataGatherJob = new DataGatherJob(ftpClient, mockMinioClient(), jobInfo.getFile(), System.currentTimeMillis());
                        dataGatherJob.major(jobInfo.getDownloadPath(), jobInfo.getUploadPath());
                    }
            );
        } catch (Exception e) {
            log.warn("doMajorFileGather ", e);
            deadLetterQueue.put(jobInfo);
        }
    }

    private void doMinorFileGather(JobInfo jobInfo) throws InterruptedException {
        try {
            IFTPClientContext.ftpClientPoolFunction(mockProperties(),
                    ftpClient -> {
                        log.debug("doMinorFileGather -> {}", jobInfo.getFile().getName());
                        DataGatherJob dataGatherJob = new DataGatherJob(ftpClient, mockMinioClient(), jobInfo.getFile(), System.currentTimeMillis());
                        dataGatherJob.minor(jobInfo.getDownloadPath(), jobInfo.getUploadPath());
                    }
            );
        } catch (Exception e) {
            deadLetterQueue.put(jobInfo);
        }
    }

    @Override
    public void setApplicationContext(@NonNull ApplicationContext applicationContext) throws BeansException {
        synchronized (this) {
            DataGatherManager.applicationContext = applicationContext;
        }
    }


    public interface PutJob {

        void put(JobInfo jobInfo);
    }

    public enum GatherPolicy implements PutJob {

        MINOR {
            @Override
            public void put(JobInfo jobInfo) {
                minorFileGatherThreadPool.execute(
                        () -> {
                            try {
                                dataGatherManager.doMinorFileGather(jobInfo);
                            } catch (InterruptedException e) {
                                throw new IFTPException(e);
                            }
                        }
                );
            }
        },

        MAJOR {
            @Override
            public void put(JobInfo jobInfo) {
                majorFileGatherThreadPool.execute(
                        () -> {
                            try {
                                dataGatherManager.doMajorFileGather(jobInfo);
                            } catch (InterruptedException e) {
                                throw new IFTPException(e);
                            }
                        }
                );
            }
        };

        private static final DataGatherManager dataGatherManager = applicationContext.getBean(DataGatherManager.class);

    }
}
