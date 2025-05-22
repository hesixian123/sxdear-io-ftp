package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.config.FtpClientProperties;
import com.sxdear.io.ftp.config.JobInfo;
import com.sxdear.io.ftp.config.ThreadPoolProperties;
import com.sxdear.io.ftp.constants.Constants;
import lombok.AllArgsConstructor;
import lombok.RequiredArgsConstructor;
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
public class DataGatherFactory {

    private static ThreadPoolProperties threadPoolProperties;
    private static final Map<String, Map<String, DataGatherInstance>> dataGatherMap = new ConcurrentHashMap<>();

    @Autowired
    public DataGatherFactory(ThreadPoolProperties threadPoolProperties) {
        synchronized (DataGatherFactory.class) {
            DataGatherFactory.threadPoolProperties = threadPoolProperties;
        }
    }


    protected static DataGatherInstance getDataGather(FtpClientProperties properties, JobInfo jobInfo) {
        Map<String, DataGatherInstance> specifiedAddressDataGather = dataGatherMap.computeIfAbsent(Constants.gatherNode(jobInfo.getAddress(), jobInfo.getPort()), k -> new ConcurrentHashMap<>());
        return specifiedAddressDataGather.computeIfAbsent(jobInfo.getGatherDevice(),
                k -> IMinioClientContext.minioClientPoolStream(
                        minioClient -> new DataGatherInstance(minioClient, properties, threadPoolProperties, jobInfo.getGatherDevice())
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

    public static Map<String, Map<String, Integer[]>> poolSize() {
        return dataGatherMap.entrySet().stream()
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        outerEntry -> outerEntry.getValue().entrySet().stream()
                                .collect(Collectors.toMap(
                                        Map.Entry::getKey,
                                        innerEntry -> innerEntry.getValue().monitor().poolSize()
                                ))
                ));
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
            if (Objects.nonNull(dataGatherInstance)) {
                boolean isSubmit = dataGatherInstance.submit(jobInfo, policy);
                if (isSubmit) {
                    function.submit(dataGatherInstance);
                }
            }
        }

        protected interface SubmitFunction {
            void submit(DataGatherInstance dataGatherInstance);
        }
    }
}
