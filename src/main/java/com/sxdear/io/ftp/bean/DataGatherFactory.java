package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.config.FtpClientProperties;
import com.sxdear.io.ftp.config.JobInfo;
import com.sxdear.io.ftp.constants.Constants;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

@Slf4j
@Component
public class DataGatherFactory implements InitializingBean {

    private static ThreadPoolExecutor majorFileGatherThreadPool;
    private static ThreadPoolExecutor minorFileGatherThreadPool;
    private static ThreadPoolExecutor deadLetterFileGatherThreadPool;

    private static final Map<String, Map<String, DataGatherInstance>> dataGatherMap = new ConcurrentHashMap<>();
    private static final ScheduledExecutorService scheduleDemon = new ScheduledThreadPoolExecutor(1, new DefaultThreadFactory("data-gather-schedule"));

    @Autowired
    public void setThreadPoolExecutor(
            @Qualifier(value = "majorFileGatherThreadPool") ThreadPoolExecutor majorFileGatherThreadPool,
            @Qualifier(value = "minorFileGatherThreadPool")ThreadPoolExecutor minorFileGatherThreadPool,
            @Qualifier(value = "deadLetterFileGatherThreadPool")ThreadPoolExecutor deadLetterFileGatherThreadPool
    ) {
        synchronized (this) {
            DataGatherFactory.majorFileGatherThreadPool = majorFileGatherThreadPool;
            DataGatherFactory.minorFileGatherThreadPool = minorFileGatherThreadPool;
            DataGatherFactory.deadLetterFileGatherThreadPool = deadLetterFileGatherThreadPool;
        }
    }

    protected static DataGatherInstance getDataGather(FtpClientProperties properties, JobInfo jobInfo) {
        Map<String, DataGatherInstance> specifiedAddressDataGather = dataGatherMap.computeIfAbsent(Constants.gatherNode(jobInfo.getAddress(), jobInfo.getPort()), k -> new ConcurrentHashMap<>());
        return specifiedAddressDataGather.computeIfAbsent(jobInfo.getGatherDevice(),
                k -> IMinioClientContext.minioClientPoolStream(
                        minioClient -> new DataGatherInstance(minioClient, properties)
                )
        );
    }

    public static void removeByGatherNode(String gatherNode) {
        Optional.of(dataGatherMap)
                .map(m1 -> m1.remove(gatherNode))
                .map(Map::values)
                .ifPresent(m2 -> m2.forEach(DataGatherInstance::close));
        log.warn("Data gather instance closed. gatherNode:{}", gatherNode);
    }

    public static void removeByGatherDevice(String gatherNode, String gatherDevice) {
        Optional.of(dataGatherMap)
                .map(m1 -> m1.get(gatherNode))
                .map(m2 -> m2.remove(gatherDevice))
                .ifPresent(DataGatherInstance::close);
        log.warn("Data gather instance closed. gatherNode:{}, flow id:{}", gatherNode, gatherDevice);
    }

    public static Map<String, Map<String, List<List<String>>>> queueFiles() {
        return dataGatherMap.entrySet().stream()
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        outerEntry -> outerEntry.getValue().entrySet().stream()
                                .collect(Collectors.toMap(
                                        Map.Entry::getKey,
                                        innerEntry -> List.of(
                                                innerEntry.getValue().monitor().minorFiles(),
                                                innerEntry.getValue().monitor().majorFiles(),
                                                innerEntry.getValue().monitor().deadFiles()
                                        )
                                ))
                ));
    }

    public static Map<String, Map<String, Integer[]>> queueSize() {
        return dataGatherMap.entrySet().stream()
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        outerEntry -> outerEntry.getValue().entrySet().stream()
                                .collect(Collectors.toMap(
                                        Map.Entry::getKey,
                                        innerEntry -> innerEntry.getValue().monitor().queueSize()
                                ))
                ));
    }


    @Override
    public void afterPropertiesSet() {
        scheduleDemon.scheduleWithFixedDelay(
                () -> ThreadPoolExecutorWrapper.alwaysMultiTaskExecutor(
                        dataGatherMap.values().stream().map(Map::values).flatMap(Collection::stream).collect(Collectors.toList()),
                        deadLetterFileGatherThreadPool,
                        DataGatherInstance::executeDeadLetterJob
                ), 1, 5, TimeUnit.SECONDS
        );
    }


    public interface PutJob {

        default void submit(FtpClientProperties properties, JobInfo jobInfo) {
            log.debug("[{}] -> Gather job already submitted. file name = {}", jobInfo.getGatherDevice(), jobInfo.getFile().getName());
        }
    }

    public enum GatherPolicy implements PutJob {

        MINOR {
            @Override
            public void submit(FtpClientProperties properties, JobInfo jobInfo) {
                doSubmit(properties, jobInfo, this,
                        dataGatherInstance -> {
                            minorFileGatherThreadPool.submit(dataGatherInstance::executeMinorJob);
                            super.submit(properties, jobInfo);
                        }
                );

            }
        },

        MAJOR {
            @Override
            public void submit(FtpClientProperties properties, JobInfo jobInfo) {
                doSubmit(properties, jobInfo, this,
                        dataGatherInstance -> {
                            majorFileGatherThreadPool.submit(dataGatherInstance::executeMajorJob);
                            super.submit(properties, jobInfo);
                        }
                );
            }


        };

        protected void doSubmit(FtpClientProperties properties, JobInfo jobInfo, GatherPolicy policy, SubmitFunction function) {
            DataGatherInstance dataGatherInstance = DataGatherFactory.getDataGather(properties, jobInfo);
            if (Objects.nonNull(dataGatherInstance)) {
                try {
                    boolean isSubmit = dataGatherInstance.submit(jobInfo, policy);
                    if (isSubmit) {
                        function.submit(dataGatherInstance);
                    } else {
                        submitDeadLetterQueue(jobInfo, policy, dataGatherInstance);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    submitDeadLetterQueue(jobInfo, policy, dataGatherInstance);
                }
            }
        }

        private void submitDeadLetterQueue(JobInfo jobInfo, GatherPolicy policy, DataGatherInstance dataGatherInstance) {
            log.warn("[{}] Queue {} is full. file name = {}", jobInfo.getGatherDevice(), policy, jobInfo.getFile().getName());
            dataGatherInstance.submitDeadLetterQueue(jobInfo);
        }

        protected interface SubmitFunction {
            void submit(DataGatherInstance dataGatherInstance);
        }
    }
}
