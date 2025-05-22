package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.config.FtpClientProperties;
import com.sxdear.io.ftp.config.JobInfo;
import com.sxdear.io.ftp.config.SyncFileInfoGather;
import com.sxdear.io.ftp.config.ThreadPoolProperties;
import com.sxdear.io.ftp.constants.Constants;
import com.sxdear.io.ftp.exceptions.IFTPException;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.stream.Collectors;

@Slf4j
public class DataGatherInstance implements AutoCloseable {

    private final IMinioClient minioClient;
    private final FtpClientProperties properties;

    private final Map<String, Integer> deadJobRetryTable = new ConcurrentHashMap<>();

    private final ConcurrentLinkedQueue<JobInfo> deadLetterQueue = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<JobInfo> minorQueue = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<JobInfo> majorQueue = new ConcurrentLinkedQueue<>();
    private final Monitor monitor;

    private final ThreadPoolExecutor majorFileGatherThreadPool;
    private final ThreadPoolExecutor minorFileGatherThreadPool;
    private final ThreadPoolExecutor deadLetterFileGatherThreadPool;

    public DataGatherInstance(IMinioClient minioClient, FtpClientProperties properties, ThreadPoolProperties threadPoolProperties, String gatherDevice) {
        this.minioClient = minioClient;
        this.properties = properties;
        this.monitor = new Monitor();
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


    }

    public boolean submit(JobInfo jobInfo, DataGatherFactory.GatherPolicy gatherPolicy) {
        return switch (gatherPolicy) {
            case MINOR -> minorQueue.offer(jobInfo);
            case MAJOR -> majorQueue.offer(jobInfo);
        };
    }

    public Monitor monitor() {
        return monitor;
    }

    public class Monitor {

        public Integer[] queueSize() {
            return new Integer[]{minorQueue.size(), majorQueue.size(), deadLetterQueue.size()};
        }

        public Integer[] poolSize() {
            return new Integer[]{
                    minorFileGatherThreadPool.getQueue().size(),
                    majorFileGatherThreadPool.getQueue().size(),
                    deadLetterFileGatherThreadPool.getQueue().size()};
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

        private static List<String> queueFiles(ConcurrentLinkedQueue<JobInfo> queue) {
            return Arrays.stream(queue.toArray())
                    .filter(Objects::nonNull)
                    .map(o -> (JobInfo) o)
                    .map(jobInfo -> jobInfo.getFile().getName())
                    .collect(Collectors.toList());
        }
    }

    @Override
    public void close() {
        deadJobRetryTable.clear();
        deadLetterQueue.clear();
        minorQueue.clear();
        majorQueue.clear();
        majorFileGatherThreadPool.shutdown();
        minorFileGatherThreadPool.shutdown();
        deadLetterFileGatherThreadPool.shutdown();
    }


    private interface Execute {

        void exec() throws InterruptedException;
    }

    private void execute(Execute exec) {
        try {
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
        if (Objects.nonNull(syncFileInfoGather)) {
            if (StringUtils.isBlank(syncFileInfoGather.getMinioUrl())) {
                addDeadLetterQueue(jobInfo);
                if (Objects.nonNull(syncFileInfoGather.getTempPath())) {
                    Files.deleteIfExists(syncFileInfoGather.getTempPath());
                }
            } else {
                jobInfo.getFuture().complete(syncFileInfoGather.ftpClient(ftpClient));
            }
        }
    }

    private void addDeadLetterQueue(JobInfo jobInfo) {
        Integer retryCount = deadJobRetryTable.merge(jobInfo.toString(), 1, (ov, nv) -> ov < 3 ? ov + 1 : ov);
        if (retryCount < properties.getCommonProperties().getDeadRetry()) {
            deadLetterQueue.offer(jobInfo);
            log.warn("Minor file to dead letter queue. filename = {}", jobInfo.getFile().getName());
            executeDeadLetterJob();
            DataGatherMonitor.MonitorGatheringFiles.removeMonitorFile(Constants.gatherNode(jobInfo.getAddress(), jobInfo.getPort()), jobInfo.getGatherDevice(), jobInfo.getFile().getName());
        } else {
            deadJobRetryTable.remove(jobInfo.toString());
        }
    }

}
