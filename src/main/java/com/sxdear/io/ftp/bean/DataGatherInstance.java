package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.config.FtpClientProperties;
import com.sxdear.io.ftp.config.JobInfo;
import com.sxdear.io.ftp.config.SyncFileInfoGather;
import com.sxdear.io.ftp.config.ThreadPoolProperties;
import com.sxdear.io.ftp.constants.Constants;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

@Slf4j
@Component
@Scope(ConfigurableBeanFactory.SCOPE_PROTOTYPE)
public class DataGatherInstance implements DisposableBean {

    private final AtomicBoolean enabled;
    private final AtomicLong active;

    private final IMinioClient minioClient;
    private FtpClientProperties properties;
    private final ThreadPoolProperties threadPoolProperties;

    private final Map<String, Integer> deadJobRetryTable = new ConcurrentHashMap<>();

    private final ConcurrentLinkedQueue<JobInfo> deadLetterQueue = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<JobInfo> minorQueue = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<JobInfo> majorQueue = new ConcurrentLinkedQueue<>();
    private final Monitor monitor;
    private String gatherNode;
    private String gatherDevice;
    private Long period;

    private ThreadPoolExecutor majorFileGatherThreadPool;
    private ThreadPoolExecutor minorFileGatherThreadPool;
    private ThreadPoolExecutor deadLetterFileGatherThreadPool;

    public DataGatherInstance(ThreadPoolProperties threadPoolProperties, IMinioClient minioClient) {
        this.enabled = new AtomicBoolean(true);
        this.active = new AtomicLong(0);

        this.monitor = new Monitor(LocalDateTime.now());
        this.minioClient = minioClient;
        this.threadPoolProperties = threadPoolProperties;
    }

    public DataGatherInstance setProperties(FtpClientProperties properties) {
        this.properties = properties;
        return this;
    }

    public String gatherNode() {
        return gatherNode;
    }

    public String gatherDevice() {
        return gatherDevice;
    }

    public Long period() {
        return period;
    }

    public boolean enabled() {
        return enabled.get();
    }

    public boolean active() {
        return active.get() > 0;
    }

    public boolean submit(JobInfo jobInfo, DataGatherFactory.GatherPolicy gatherPolicy) {
        boolean isSubmit = switch (gatherPolicy) {
            case MINOR -> minorQueue.offer(jobInfo);
            case MAJOR -> majorQueue.offer(jobInfo);
        };
        if (isSubmit) {
            active.getAndIncrement();
        }
        return isSubmit;
    }

    public Monitor monitor() {
        return monitor;
    }

    @Override
    public void destroy() {
        log.info("[{}] -> Data gather instance is about to be destroyed.", gatherDevice);
        enabled.set(false);
        deadJobRetryTable.clear();
        deadLetterQueue.clear();
        minorQueue.clear();
        majorQueue.clear();
        majorFileGatherThreadPool.shutdown();
        minorFileGatherThreadPool.shutdown();
        deadLetterFileGatherThreadPool.shutdown();
    }

    public DataGatherInstance initialize(String gatherNode, String gatherDevice, Long period) {
        this.gatherNode = gatherNode;
        this.gatherDevice = gatherDevice;
        this.period = period;
        ThreadPoolProperties.ThreadInfo minor = threadPoolProperties.getMinor();
        ThreadPoolProperties.ThreadInfo major = threadPoolProperties.getMajor();
        ThreadPoolProperties.ThreadInfo dead = threadPoolProperties.getDead();
        this.minorFileGatherThreadPool = new ThreadPoolExecutor(minor.getCore(),
                minor.getMax(),
                30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(minor.getSize()),
                new DefaultThreadFactory(String.format("%s-%s", gatherDevice, "minor-thread")),
                new ThreadPoolExecutor.CallerRunsPolicy()
        );
        this.majorFileGatherThreadPool = new ThreadPoolExecutor(major.getCore(),
                major.getMax(),
                30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(major.getSize()),
                new DefaultThreadFactory(String.format("%s-%s", gatherDevice, "major-thread")),
                new ThreadPoolExecutor.CallerRunsPolicy()
        );
        this.deadLetterFileGatherThreadPool = new ThreadPoolExecutor(dead.getCore(),
                dead.getMax(),
                30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(dead.getMax()),
                new DefaultThreadFactory(String.format("%s-%s", gatherDevice, "dead-thread")),
                new ThreadPoolExecutor.CallerRunsPolicy()
        );
        return this;
    }

    public class Monitor {

        private final LocalDateTime startupTime;

        private final AtomicLong lastActiveTime = new AtomicLong(System.currentTimeMillis());

        protected void refreshActiveTime() {
            lastActiveTime.set(System.currentTimeMillis());
        }

        public Monitor(LocalDateTime startupTime) {
            this.startupTime = startupTime;
        }

        public Integer[] queueSize() {
            return new Integer[]{minorQueue.size(), majorQueue.size(), deadLetterQueue.size()};
        }

        public List<String> deadFiles() {
            return queueFiles(deadLetterQueue);
        }

        public List<String> minorFiles() {
            return queueFiles(minorQueue);
        }

        public List<String> majorFiles() {
            return queueFiles(majorQueue);
        }

        public String startupTime() {
            return startupTime.format(Constants.ymd_hms_CHN);
        }

        public Long lastActiveTime() {
            return lastActiveTime.get();
        }

        private static List<String> queueFiles(ConcurrentLinkedQueue<JobInfo> queue) {
            return Arrays.stream(queue.toArray())
                    .filter(Objects::nonNull)
                    .map(o -> (JobInfo) o)
                    .map(jobInfo -> jobInfo.getFile().getName())
                    .collect(Collectors.toList());
        }
    }


    private interface Execute {

        void exec() throws InterruptedException;
    }

    private void execute(Execute exec) {
        try {
            monitor.refreshActiveTime();
            exec.exec();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Execute queue job failed.", e);
        }
    }

    public void executeMinorJob() {
        execute(
                () -> minorFileGatherThreadPool.execute(
                        () -> doMinorFileGather(minorQueue.poll())
                )
        );
    }

    public void executeMajorJob() {
        execute(
                () -> majorFileGatherThreadPool.execute(
                        () -> doMajorFileGather(majorQueue.poll())
                )
        );
    }

    public void executeDeadLetterJob() {
        execute(
                () -> deadLetterFileGatherThreadPool.execute(
                        () -> {
                            JobInfo jobInfo = deadLetterQueue.poll();
                            if (Objects.nonNull(jobInfo)) {
                                if (jobInfo.getFile().getSize() > properties.getCommonProperties().getMinorMajorThreshold()) {
                                    doMajorFileGather(jobInfo);
                                } else {
                                    doMinorFileGather(jobInfo);
                                }
                            }
                        }
                )
        );
    }

    private void doMajorFileGather(JobInfo jobInfo) {
        try {
            fileGather(jobInfo, (info, job) -> job.major(jobInfo.getDownloadPath(), jobInfo.getUploadPath()));
        } catch (Exception e) {
            log.warn("Major file to dead letter queue. filename = {}", jobInfo.getFile().getName(), e);
            addDeadLetterQueue(jobInfo);

        }
    }

    @FunctionalInterface
    private interface JobFunction {

        SyncFileInfoGather accept(JobInfo jobInfo, DataGatherJob dataGatherJob);
    }

    private void fileGather(JobInfo jobInfo, JobFunction function) {
        IFTPClientContext.ftpClientPoolFunction(properties,
                ftpClient -> {
                    DataGatherMonitor.MonitorGatheringFiles.addMonitorFile(Constants.gatherNode(jobInfo.getAddress(), jobInfo.getPort()), jobInfo.getGatherDevice(), jobInfo.getFile().getName());
                    DataGatherJob dataGatherJob = new DataGatherJob(ftpClient, minioClient, jobInfo.getFile(), jobInfo.getGatherDevice());
                    SyncFileInfoGather syncFileInfoGather = function.accept(jobInfo, dataGatherJob);
                    decideGatherResult(jobInfo, syncFileInfoGather, ftpClient);
                }
        );
    }

    private void doMinorFileGather(JobInfo jobInfo) {
        try {
            fileGather(jobInfo, (info, job) -> job.minor(jobInfo.getDownloadPath(), jobInfo.getUploadPath()));
        } catch (Exception e) {
            log.warn("Minor file to dead letter queue. filename = {}", jobInfo.getFile().getName(), e);
            addDeadLetterQueue(jobInfo);
        }
    }

    private void decideGatherResult(JobInfo jobInfo, SyncFileInfoGather syncFileInfoGather, IFTPClient ftpClient) throws IOException {
        monitor.refreshActiveTime();
        if (Objects.nonNull(syncFileInfoGather)) {
            if (StringUtils.isBlank(syncFileInfoGather.getMinioUrl())) {
                addDeadLetterQueue(jobInfo);
                if (Objects.nonNull(syncFileInfoGather.getTempPath())) {
                    Files.deleteIfExists(syncFileInfoGather.getTempPath());
                }
            } else {
                jobInfo.getFuture().complete(syncFileInfoGather.ftpClient(ftpClient));
                active.decrementAndGet();
            }
        }
    }

    private void addDeadLetterQueue(JobInfo jobInfo) {
        Integer retryCount = deadJobRetryTable.merge(jobInfo.toString(), 1, (ov, nv) -> ov < properties.getCommonProperties().getDeadRetry() ? ov + 1 : ov);
        if (retryCount < properties.getCommonProperties().getDeadRetry()) {
            deadLetterQueue.offer(jobInfo);
            log.warn("Minor file to dead letter queue. filename = {}", jobInfo.getFile().getName());
            executeDeadLetterJob();
            DataGatherMonitor.MonitorGatheringFiles.removeMonitorFile(Constants.gatherNode(jobInfo.getAddress(), jobInfo.getPort()), jobInfo.getGatherDevice(), jobInfo.getFile().getName());
        } else {
            deadJobRetryTable.remove(jobInfo.toString());
            active.decrementAndGet();
            log.error("The retry count of the dead letter queue file has reached the upper limit. gather device = {}, file name = {}", gatherDevice, jobInfo.getFile().getName());
        }
    }



}
