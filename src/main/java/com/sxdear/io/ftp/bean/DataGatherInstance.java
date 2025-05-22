package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.config.FtpClientProperties;
import com.sxdear.io.ftp.config.JobInfo;
import com.sxdear.io.ftp.config.SyncFileInfoGather;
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
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Slf4j
public class DataGatherInstance implements AutoCloseable {

    private final IMinioClient minioClient;
    private final FtpClientProperties properties;

    private final Map<String, Integer> deadJobRetryTable = new ConcurrentHashMap<>();

    private static final ArrayBlockingQueue<JobInfo> deadLetterQueue = new ArrayBlockingQueue<>(1024);
    private static final ArrayBlockingQueue<JobInfo> minorQueue = new ArrayBlockingQueue<>(4096);
    private static final ArrayBlockingQueue<JobInfo> majorQueue = new ArrayBlockingQueue<>(2048);
    private final Monitor monitor;

    public DataGatherInstance(IMinioClient minioClient, FtpClientProperties properties) {
        this.minioClient = minioClient;
        this.properties = properties;
        this.monitor = new Monitor();
    }

    public boolean submit(JobInfo jobInfo, DataGatherFactory.GatherPolicy gatherPolicy) throws InterruptedException {
        return switch (gatherPolicy) {
            case MINOR -> minorQueue.offer(jobInfo, properties.getCommonProperties().getReadTimeout().getSeconds(), TimeUnit.SECONDS);
            case MAJOR -> majorQueue.offer(jobInfo, properties.getCommonProperties().getReadTimeout().getSeconds(), TimeUnit.SECONDS);
        };
    }

    public void submitDeadLetterQueue(JobInfo jobInfo) {
        addDeadLetterQueue(jobInfo);
    }

    public Monitor monitor() {
        return monitor;
    }



    public static class Monitor {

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

        private static List<String> queueFiles(ArrayBlockingQueue<JobInfo> queue) {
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
                () -> doMinorFileGather(
                        minorQueue.poll(5, TimeUnit.SECONDS)
                )
        );
    }

    public void executeMajorJob() {
        execute(
                () -> doMajorFileGather(
                        majorQueue.poll(5, TimeUnit.SECONDS)
                )
        );
    }

    public void executeDeadLetterJob() {
        execute(
                () -> {
                    JobInfo jobInfo = deadLetterQueue.poll(5, TimeUnit.SECONDS);
                    if (Objects.nonNull(jobInfo)) {
                        if (jobInfo.getFile().getSize() > properties.getCommonProperties().getMinorMajorThreshold()) {
                            doMajorFileGather(jobInfo);
                        } else {
                            doMinorFileGather(jobInfo);
                        }
                    }
                }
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
        try {
            Integer retryCount = deadJobRetryTable.merge(jobInfo.toString(), 1, (ov, nv) -> ov < 3 ? ov + 1 : ov);
            if (retryCount < properties.getCommonProperties().getDeadRetry()) {
                deadLetterQueue.put(jobInfo);
                log.warn("Minor file to dead letter queue. filename = {}", jobInfo.getFile().getName());
                DataGatherMonitor.MonitorGatheringFiles.removeMonitorFile(Constants.gatherNode(jobInfo.getAddress(), jobInfo.getPort()), jobInfo.getGatherDevice(), jobInfo.getFile().getName());
            } else {
                deadJobRetryTable.remove(jobInfo.toString());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IFTPException(e);
        }
    }

}
