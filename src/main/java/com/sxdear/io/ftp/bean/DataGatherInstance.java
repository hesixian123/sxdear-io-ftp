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
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

@Slf4j
public class DataGatherInstance implements AutoCloseable {

    private final IMinioClient minioClient;
    private final FtpClientProperties properties;

    private final Map<String, Integer> deadJobRetryTable = new ConcurrentHashMap<>();
    private final List<String> monitorDeadFiles = new CopyOnWriteArrayList<>();

    private final ArrayBlockingQueue<JobInfo> deadLetterQueue;
    private final ArrayBlockingQueue<JobInfo> minorQueue;
    private final ArrayBlockingQueue<JobInfo> majorQueue;

    public DataGatherInstance(IMinioClient minioClient, FtpClientProperties properties) {
        this.deadLetterQueue = new ArrayBlockingQueue<>(128);
        this.minorQueue = new ArrayBlockingQueue<>(1024);
        this.majorQueue = new ArrayBlockingQueue<>(1024);
        this.minioClient = minioClient;
        this.properties = properties;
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

    public Integer[] monitorQueueSize() {
        return new Integer[]{minorQueue.size(), majorQueue.size(), deadLetterQueue.size()};
    }

    public List<String> monitorDeadFiles() {
        return monitorDeadFiles;
    }

    @Override
    public void close() {
        deadJobRetryTable.clear();
        monitorDeadFiles.clear();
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
            IFTPClientContext.ftpClientPoolFunction(properties,
                    ftpClient -> {
                        DataGatherJob dataGatherJob = new DataGatherJob(ftpClient, minioClient, jobInfo.getFile(), jobInfo.getGatherDevice());
                        SyncFileInfoGather syncFileInfoGather = dataGatherJob.major(jobInfo.getDownloadPath(), jobInfo.getUploadPath());
                        decideGatherResult(jobInfo, syncFileInfoGather, ftpClient);
                    }
            );
        } catch (Exception e) {
            log.warn("Major file to dead letter queue. filename = {}", jobInfo.getFile().getName(), e);
            addDeadLetterQueue(jobInfo);

        }
    }

    private void doMinorFileGather(JobInfo jobInfo) {
        try {
            IFTPClientContext.ftpClientPoolFunction(properties,
                    ftpClient -> {
                        DataGatherJob dataGatherJob = new DataGatherJob(ftpClient, minioClient, jobInfo.getFile(), jobInfo.getGatherDevice());
                        SyncFileInfoGather syncFileInfoGather = dataGatherJob.minor(jobInfo.getDownloadPath(), jobInfo.getUploadPath());
                        decideGatherResult(jobInfo, syncFileInfoGather, ftpClient);
                    }
            );
        } catch (Exception e) {
            addDeadLetterQueue(jobInfo);
        }
    }

    private void decideGatherResult(JobInfo jobInfo, SyncFileInfoGather syncFileInfoGather, IFTPClient iftpClient) throws IOException {
        if (Objects.nonNull(syncFileInfoGather)) {
            if (StringUtils.isBlank(syncFileInfoGather.getMinioUrl())) {
                addDeadLetterQueue(jobInfo);
                if (Objects.nonNull(syncFileInfoGather.getTempPath())) {
                    Files.deleteIfExists(syncFileInfoGather.getTempPath());
                }
            } else {
                monitorDeadFiles.remove(jobInfo.getFile().getName());
                jobInfo.getFuture().complete(syncFileInfoGather.ftpClient(iftpClient));
            }
        }
    }

    private void addDeadLetterQueue(JobInfo jobInfo) {
        try {
            Integer retryCount = deadJobRetryTable.merge(jobInfo.toString(), 1, (ov, nv) -> ov < 3 ? ov + 1 : ov);
            if (retryCount < properties.getCommonProperties().getDeadRetry()) {
                deadLetterQueue.put(jobInfo);
                log.warn("Minor file to dead letter queue. filename = {}", jobInfo.getFile().getName());
                monitorDeadFiles.add(jobInfo.getFile().getName());
                DataGatherMonitor.MonitorRunningFile.removeMonitorFile(Constants.gatherNode(jobInfo.getAddress(), jobInfo.getPort()), jobInfo.getGatherDevice(), jobInfo.getFile().getName());
            } else {
                deadJobRetryTable.remove(jobInfo.toString());
                monitorDeadFiles.remove(jobInfo.getFile().getName());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IFTPException(e);
        }
    }

}
