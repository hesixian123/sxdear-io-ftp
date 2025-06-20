package com.sxdear.io.ftp.bean;

import com.alibaba.fastjson.JSON;
import com.sxdear.io.ftp.config.FtpClientProperties;
import com.sxdear.io.ftp.config.JobInfo;
import com.sxdear.io.ftp.config.SyncFileInfoGather;
import com.sxdear.io.ftp.config.ThreadPoolProperties;
import com.sxdear.io.ftp.constants.Constants;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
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

    private final Monitor monitor;
    private String gatherNode;
    private String gatherDevice;
    private Long period;

    private LinearControlActuator<JobInfo> majorFileGatherActuator;
    private SemaphoreControlActuator<JobInfo> minorFileGatherActuator;
    private LinearControlActuator<JobInfo> deadLetterFileGatherActuator;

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

    public synchronized void submit(JobInfo jobInfo, DataGatherFactory.GatherPolicy gatherPolicy) {
        switch (gatherPolicy) {
            case MINOR -> minorFileGatherActuator.add(jobInfo);
            case MAJOR -> majorFileGatherActuator.add(jobInfo);
        }
        monitor.refreshActiveTime();
        active.getAndIncrement();
    }

    public Monitor monitor() {
        return monitor;
    }

    @Override
    public void destroy() {
        log.info("[{}] -> Data gather instance is about to be destroyed.", gatherDevice);
        enabled.set(false);
        deadJobRetryTable.clear();
        majorFileGatherActuator.stop();
        minorFileGatherActuator.stop();
        deadLetterFileGatherActuator.stop();
    }

    public DataGatherInstance initialize(String gatherNode, String gatherDevice, Long period) {
        this.gatherNode = gatherNode;
        this.gatherDevice = gatherDevice;
        this.period = period;
        this.minorFileGatherActuator = new SemaphoreControlActuator<>(
                threadPoolProperties.getMinor().getCore(),
                String.format("%s-%s", gatherDevice, "minor-thread"),
                this::minorFileGather
        );
        this.majorFileGatherActuator = new LinearControlActuator<>(
                String.format("%s-%s", gatherDevice, "major-thread"),
                this::majorFileGather
        );
        this.deadLetterFileGatherActuator = new LinearControlActuator<>(
                String.format("%s-%s", gatherDevice, "dead-thread"),
                this::deadFileGather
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
            return new Integer[]{
                    minorFileGatherActuator.elements().size(),
                    majorFileGatherActuator.elements().size(),
                    deadLetterFileGatherActuator.elements().size()
            };
        }

        public List<String> deadFiles() {
            return queueFiles(deadLetterFileGatherActuator.elements());
        }

        public List<String> minorFiles() {
            return queueFiles(minorFileGatherActuator.elements());
        }

        public List<String> majorFiles() {
            return queueFiles(majorFileGatherActuator.elements());
        }

        public String startupTime() {
            return startupTime.format(Constants.ymd_hms_CHN);
        }

        public Long lastActiveTime() {
            return lastActiveTime.get();
        }

        private static List<String> queueFiles(List<Object> queue) {
            return queue.stream()
                    .filter(Objects::nonNull)
                    .map(o -> (JobInfo) o)
                    .map(jobInfo -> jobInfo.getFile().getName())
                    .collect(Collectors.toList());
        }
    }

    private void minorFileGather(JobInfo jobInfo) {
        try {
            fileGather(jobInfo, (info, job) -> job.minor(jobInfo.getDownloadPath(), jobInfo.getUploadPath()));
        } catch (Exception e) {
            log.warn("Minor file to dead letter queue. filename = {}", jobInfo.getFile().getName(), e);
            addDeadLetterQueue(jobInfo);
        }
    }

    private void majorFileGather(JobInfo jobInfo) {
        try {
            fileGather(jobInfo, (info, job) -> job.major(jobInfo.getDownloadPath(), jobInfo.getUploadPath()));
        } catch (Exception e) {
            log.warn("Major file to dead letter queue. filename = {}", jobInfo.getFile().getName(), e);
            addDeadLetterQueue(jobInfo);

        }
    }

    private void deadFileGather(JobInfo jobInfo) {
        if (jobInfo.getFile().getSize() > properties.getCommonProperties().getMinorMajorThreshold()) {
            majorFileGather(jobInfo);
        } else {
            minorFileGather(jobInfo);
        }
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
        String gatheredNode = Constants.gatherNode(jobInfo.getAddress(), jobInfo.getPort());
        if (retryCount < properties.getCommonProperties().getDeadRetry()) {
            deadLetterFileGatherActuator.add(jobInfo);
            log.warn("Minor file to dead letter queue. filename = {}", jobInfo.getFile().getName());
        } else {
            deadJobRetryTable.remove(jobInfo.toString());
            active.decrementAndGet();
            log.error("The retry count of the dead letter queue file has reached the upper limit. gather device = {}, file name = {}", gatherDevice, jobInfo.getFile().getName());
        }
        DataGatherMonitor.MonitorGatheringFiles.removeMonitorFile(gatheredNode, jobInfo.getGatherDevice(), jobInfo.getFile().getName());
    }

    @FunctionalInterface
    private interface JobFunction {

        SyncFileInfoGather accept(JobInfo jobInfo, DataGatherJob dataGatherJob);
    }

}
