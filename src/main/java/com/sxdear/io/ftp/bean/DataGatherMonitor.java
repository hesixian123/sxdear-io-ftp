package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.exceptions.IFTPException;
import com.sxdear.io.ftp.utils.FileUtils;
import lombok.AllArgsConstructor;
import lombok.Getter;
import org.apache.commons.pool2.PooledObjectState;
import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.apache.commons.pool2.impl.DefaultPooledObjectInfo;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.lang.management.ManagementFactory;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.stream.Collectors;

@Component
public class DataGatherMonitor {

    private static List<ThreadPoolExecutor> threadPools;

    @Autowired
    public void setThreadPools(List<ThreadPoolExecutor> threadPools) {
        synchronized (this) {
            DataGatherMonitor.threadPools = threadPools;
        }
    }

    private static Map<String, Map<Object, Long>> ftpClientMonitor() {
        return IFTPClientContext.getFtpClientFactoryPools().entrySet().stream().collect(Collectors.toMap(
                Map.Entry::getKey,
                entry -> entry.getValue().listAllObjects().stream().collect(Collectors.groupingBy(DataGatherMonitor::getClientState, Collectors.counting()))
        ));
    }

    private static Map<PooledObjectState, Long> minioClientMonitor() {
        return IMinioClientContext.getMinioClientPools().listAllObjects().stream().collect(Collectors.groupingBy(DataGatherMonitor::getClientState, Collectors.counting()));
    }

    private static List<ThreadPoolInfo> threadPoolMonitor() {
        return threadPools.stream().map(
                pool -> new ThreadPoolInfo(getPoolName(pool), pool.getCorePoolSize(), pool.getActiveCount(), pool.getPoolSize(), pool.getQueue().size())
        ).collect(Collectors.toList());
    }

    private static PooledObjectState getClientState(DefaultPooledObjectInfo objectInfo) {
        try {
            Field pooledObject = objectInfo.getClass().getDeclaredField("pooledObject");
            pooledObject.setAccessible(true);
            Object object = pooledObject.get(objectInfo);
            if (Objects.nonNull(object) && object instanceof DefaultPooledObject) {
                DefaultPooledObject defaultPooledObject = (DefaultPooledObject) object;
                return defaultPooledObject.getState();
            }
            throw new IFTPException("The connection status was not obtained.");
        } catch (NoSuchFieldException | IllegalAccessException e) {
            throw new IFTPException(e);
        }
    }

    @Getter
    @AllArgsConstructor
    public static class ThreadPoolInfo {

        private String name;

        private Integer core;

        private Integer active;

        private Integer size;

        private Integer queue;

    }

    @Getter
    public static class GatherMonitorInfo {

        private Map<String, Object> system;

        private Map<String, Map<Object, Long>> ftpClients;

        private Map<PooledObjectState, Long> minioClients;

        private List<ThreadPoolInfo> threadPools;

        private Map<String, Map<String, List<List<String>>>> queueFiles;

        private Map<String, Map<String, List<String>>> gatherFiles;

        private Map<String, Map<String, Integer[]>> queueSize;

        public GatherMonitorInfo system(Map<String, Object> system) {
            this.system = system;
            return this;
        }

        public GatherMonitorInfo ftpClients(Map<String, Map<Object, Long>> ftpClients) {
            this.ftpClients = ftpClients;
            return this;
        }

        public GatherMonitorInfo minioClients(Map<PooledObjectState, Long> minioClients) {
            this.minioClients = minioClients;
            return this;
        }

        public GatherMonitorInfo threadPools(List<ThreadPoolInfo> threadPools) {
            this.threadPools = threadPools;
            return this;
        }

        public GatherMonitorInfo queueFiles(Map<String, Map<String, List<List<String>>>> queueFiles) {
            this.queueFiles = queueFiles;
            return this;
        }

        public GatherMonitorInfo gatherFiles(Map<String, Map<String, List<String>>> gatherFiles) {
            this.gatherFiles = gatherFiles;
            return this;
        }

        public GatherMonitorInfo queueSize(Map<String, Map<String, Integer[]>> queueSize) {
            this.queueSize = queueSize;
            return this;
        }
    }

    private static String getPoolName(ThreadPoolExecutor executor) {
        try {
            ThreadFactory factory = executor.getThreadFactory();
            if (factory instanceof DefaultThreadFactory) {
                Field prefixField = factory.getClass().getDeclaredField("prefix");
                prefixField.setAccessible(true);
                return (String) prefixField.get(factory);
            }
        } catch (Exception e) {
            return "UnnamedPool-" + executor.hashCode();
        }
        return "CustomFactoryPool";
    }

    public static GatherMonitorInfo gatherMonitor() {
        return new GatherMonitorInfo()
                .system(
                        Map.of(
                                "os name", System.getProperty("os.name"),
                                "java version", System.getProperty("java.version"),
                                "available processors", String.format("%sC", Runtime.getRuntime().availableProcessors()),
                                "total memory", String.format("%sMB", FileUtils.bytesToMB(Runtime.getRuntime().totalMemory())),
                                "max memory", String.format("%sMB", FileUtils.bytesToMB(Runtime.getRuntime().maxMemory())),
                                "free memory", String.format("%sMB", FileUtils.bytesToMB(Runtime.getRuntime().freeMemory())),
                                "active threads", ManagementFactory.getThreadMXBean().getThreadCount(),
                                "jvm run param", ManagementFactory.getRuntimeMXBean().getInputArguments()
                        )
                )
                .ftpClients(ftpClientMonitor())
                .minioClients(minioClientMonitor())
                .threadPools(threadPoolMonitor())
                .queueFiles(MonitorDateGatherInstance.getMonitorQueueFiles())
                .gatherFiles(MonitorGatheringFiles.getMonitorRunningFiles())
                .queueSize(MonitorDateGatherInstance.getMonitorQueueSize());
    }


    public static class MonitorGatheringFiles {

        private MonitorGatheringFiles() {}

        @Getter
        private static final Map<String, Map<String, List<String>>> monitorRunningFiles = new ConcurrentHashMap<>();

        public static void removeMonitorFile(String gatherNode, String gatherDevice, String filename) {
            Optional.of(monitorRunningFiles)
                    .map(m1 -> m1.get(gatherNode))
                    .map(m2 -> m2.get(gatherDevice))
                    .ifPresent(set -> set.remove(filename));
        }

        public static void removeMonitorByGatherDevice(String gatherNode, String gatherDevice) {
            Optional.of(monitorRunningFiles)
                    .map(m1 -> m1.get(gatherNode))
                    .ifPresent(m2 -> m2.remove(gatherDevice));
        }

        public static void addMonitorFile(String gatherNode, String gatherDevice, String filename) {
            monitorRunningFiles.computeIfAbsent(gatherNode, k -> new ConcurrentHashMap<>()).computeIfAbsent(gatherDevice, f -> new CopyOnWriteArrayList<>()).add(filename);
        }

        public static void removeMonitorByGatherNode(String gatherNode) {
            monitorRunningFiles.remove(gatherNode);
        }

    }

    public static class MonitorDateGatherInstance {

        private MonitorDateGatherInstance() {}

        public static void removeByGatherNode(String gatherNode) {
            DataGatherFactory.removeByGatherNode(gatherNode);
        }

        public static void removeByGatherDevice(String gatherNode, String gatherDevice) {
            DataGatherFactory.removeByGatherDevice(gatherNode, gatherDevice);
        }

        public static Map<String, Map<String, List<List<String>>>> getMonitorQueueFiles() {
            return DataGatherFactory.queueFiles();
        }

        public static Map<String, Map<String, Integer[]>> getMonitorQueueSize() {
            return DataGatherFactory.queueSize();
        }

    }

}
