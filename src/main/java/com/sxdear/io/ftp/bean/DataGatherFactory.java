package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.config.FtpClientProperties;
import com.sxdear.io.ftp.config.JobInfo;
import com.sxdear.io.ftp.constants.Constants;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.*;
import java.util.stream.Collectors;

@Slf4j
@Component
public class DataGatherFactory implements InitializingBean {

    private static ApplicationContext applicationContext;
    private static final Map<String, Map<String, DataGatherInstance>> dataGatherMap = new ConcurrentHashMap<>();

    private static final ScheduledExecutorService dataGatherTimedRecycling = Executors.newSingleThreadScheduledExecutor(new DefaultThreadFactory("data-gather-timed-recycling"));

    public DataGatherFactory() {
        Runtime.getRuntime().addShutdownHook(new Thread(
                () -> {
                    dataGatherMap.values().forEach(
                            instanceMapping -> instanceMapping.values().forEach(DataGatherInstance::destroy)
                    );
                    dataGatherMap.clear();
                    log.info("Data gather factory already closed and data gather instances destroy.");
                }
        ));
    }

    @Autowired
    public DataGatherFactory(ApplicationContext applicationContext) {
        synchronized (DataGatherFactory.class) {
            DataGatherFactory.applicationContext = applicationContext;
        }
    }


    protected static DataGatherInstance getDataGather(FtpClientProperties properties, JobInfo jobInfo) {
        Map<String, DataGatherInstance> specifiedAddressDataGather = dataGatherMap.computeIfAbsent(Constants.gatherNode(jobInfo.getAddress(), jobInfo.getPort()), k -> new ConcurrentHashMap<>());
        return specifiedAddressDataGather.computeIfAbsent(jobInfo.getGatherDevice(),
                k -> {
                    DataGatherInstance instance = applicationContext.getBean(DataGatherInstance.class);
                    return instance.setProperties(properties).initialize(
                            Constants.gatherNode(jobInfo.getAddress(), jobInfo.getPort()),
                            jobInfo.getGatherDevice(),
                            jobInfo.getPeriod()
                    );
                }
        );
    }

    public static void removeByGatherNode(String gatherNode) {
        Optional.of(dataGatherMap)
                .map(m1 -> m1.remove(gatherNode))
                .map(Map::values)
                .ifPresent(m2 -> m2.forEach(DataGatherInstance::destroy));
        log.warn("Data gather instance closed. gatherNode:{}", gatherNode);
    }

    public static void removeByGatherDevice(String gatherNode, String gatherDevice) {
        Optional.of(dataGatherMap)
                .map(m1 -> m1.get(gatherNode))
                .map(m2 -> m2.remove(gatherDevice))
                .ifPresent(DataGatherInstance::destroy);
        log.info("Data gather instance closed. gatherNode:{}, flow id:{}", gatherNode, gatherDevice);
    }

    public static Map<String, Map<String, Map<String, List<String>>>> queueFiles() {
        return dataGatherMap.entrySet().stream()
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        outerEntry -> outerEntry.getValue().entrySet().stream()
                                .collect(Collectors.toMap(
                                        Map.Entry::getKey,
                                        innerEntry -> Map.of(
                                                "minor", innerEntry.getValue().monitor().minorFiles(),
                                                "major", innerEntry.getValue().monitor().majorFiles(),
                                                "dead", innerEntry.getValue().monitor().deadFiles()
                                        )
                                ))
                ));
    }

    public static Map<String, Map<String, Map<String, String>>> startupTime() {
        return dataGatherMap.entrySet().stream()
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        outerEntry -> outerEntry.getValue().entrySet().stream()
                                .collect(Collectors.toMap(
                                        Map.Entry::getKey,
                                        innerEntry -> Map.of(
                                                "time", innerEntry.getValue().monitor().startupTime()
                                        )
                                ))
                ));
    }

    public static Map<String, Map<String, Map<String, String>>> lastActiveTime() {
        return dataGatherMap.entrySet().stream()
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        outerEntry -> outerEntry.getValue().entrySet().stream()
                                .collect(Collectors.toMap(
                                        Map.Entry::getKey,
                                        innerEntry -> Map.of(
                                                "time", LocalDateTime.ofInstant(
                                                                Instant.ofEpochMilli(innerEntry.getValue().monitor().lastActiveTime()),
                                                                ZoneId.systemDefault()
                                                ).format(Constants.ymd_hms_CHN)
                                        )
                                ))
                ));
    }

    public static Map<String, Map<String, Map<String, Integer>>> queueSize() {
        return dataGatherMap.entrySet().stream()
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        outerEntry -> outerEntry.getValue().entrySet().stream()
                                .collect(Collectors.toMap(
                                        Map.Entry::getKey,
                                        innerEntry -> {
                                            Integer[] queueSize = innerEntry.getValue().monitor().queueSize();
                                            return Map.of(
                                                    "minor", queueSize[0],
                                                    "major", queueSize[1],
                                                    "dead", queueSize[2]
                                            );
                                        }
                                ))
                ));
    }

    @Override
    public void afterPropertiesSet() {
        dataGatherTimedRecycling.scheduleWithFixedDelay(
                () -> {
                    for (Map<String, DataGatherInstance> instanceMapping : dataGatherMap.values()) {
                        instanceMapping.values().removeIf(
                                instance -> {
                                    long inactive = Duration.ofMillis(System.currentTimeMillis() - instance.monitor().lastActiveTime()).toSeconds();
                                    boolean isInactiveWindow = inactive < instance.period() * 0.75 && inactive > Constants.DEFAULT_INACTIVE_DESTROY_TIME.toSeconds();
                                    if (Boolean.FALSE.equals(instance.active()) && isInactiveWindow) {
                                        instance.destroy();
                                        log.info("Data gather instance already destroyed. gather instance = {}", instance.gatherDevice());
                                        DataGatherMonitor.removeByGatherDevice(instance.gatherNode(), instance.gatherDevice());
                                        return true;
                                    }
                                    return false;
                                }
                        );
                    }
                }, 1, 2, TimeUnit.MINUTES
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
                            dataGatherInstance.executeMinorJob();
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
                            dataGatherInstance.executeMajorJob();
                            super.submit(properties, jobInfo);
                        }
                );
            }

        };

        protected void doSubmit(FtpClientProperties properties, JobInfo jobInfo, GatherPolicy policy, SubmitFunction function) {
            DataGatherInstance dataGatherInstance = DataGatherFactory.getDataGather(properties, jobInfo);
            instanceSubmit(properties, jobInfo, policy, function, dataGatherInstance);
        }

        private void instanceSubmit(FtpClientProperties properties, JobInfo jobInfo, GatherPolicy policy, SubmitFunction function, DataGatherInstance dataGatherInstance) {
            if (Objects.nonNull(dataGatherInstance)) {
                if (dataGatherInstance.enabled()) {
                    boolean isSubmit = dataGatherInstance.submit(jobInfo, policy);
                    if (isSubmit) {
                        function.submit(dataGatherInstance);
                    }
                } else {
                    log.warn("Data gather instance already destroy. data gather instance = {}", jobInfo.getGatherDevice());
                    DataGatherInstance instance = Retryable.retryableCompletableFuture(5, Duration.ofMillis(100), 1.5, Objects::nonNull,
                            () -> CompletableFuture.supplyAsync(
                                    () -> DataGatherFactory.getDataGather(properties, jobInfo)
                            )
                    );
                    if (Objects.nonNull(instance)) {
                        log.info("Data gather instance already recreated. data gather instance = {}", jobInfo.getGatherDevice());
                        instanceSubmit(properties, jobInfo, policy, function, instance);
                    } else {
                        throw new RuntimeException("Data gather instance not created. data gather instance = " + jobInfo.getGatherDevice());
                    }
                }

            }
        }

        protected interface SubmitFunction {
            void submit(DataGatherInstance dataGatherInstance);
        }
    }
}
