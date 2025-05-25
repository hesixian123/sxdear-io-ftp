package com.sxdear.io.ftp.bean;

import com.sun.management.OperatingSystemMXBean;
import com.sxdear.io.ftp.constants.Constants;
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
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;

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

        private Map<String, Object> client;

        private Map<String, Map<String, Map<String, Object>>> gatherInfo;

        public GatherMonitorInfo system(Map<String, Object> system) {
            this.system = system;
            return this;
        }

        public GatherMonitorInfo client(Map<String, Object> client) {
            this.client = client;
            return this;
        }

        public GatherMonitorInfo gatherInfo(Map<String, Map<String, Map<String, Object>>> gatherInfo) {
            this.gatherInfo = gatherInfo;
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
                .client(
                        Map.of(
                                "ftp client", ftpClientMonitor(),
                                "minio client", minioClientMonitor(),
                                "thread pools", threadPoolMonitor()
                        )
                ).gatherInfo(
                        merge(
                                Stream.of(
                                        convertAndTag("waiting files", merge(
                                                    Stream.of(
                                                            convertAndTag("files", MonitorDateGatherInstance.getMonitorQueueFiles()),
                                                            convertAndTag("size", MonitorDateGatherInstance.getMonitorQueueSize())
                                                    )
                                            )
                                        ),
                                        convertAndTag("ongoing files", MonitorGatheringFiles.getMonitorGatheringFiles()),
                                        convertAndTag("finished files", MonitorGatherFinishFiles.getFinishedFiles())
                                )
                        )
                );
    }

    public static <T> Map<String, Map<String, Map<String, Object>>> merge(Stream<Map<String, Map<String, Map<String, Object>>>> gatherInfoStream) {
        return gatherInfoStream.flatMap(map -> map.entrySet().stream())
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        Map.Entry::getValue,
                        (map1, map2) -> {
                            map2.forEach((k, v) ->
                                    map1.merge(k, v, (innerMap1, innerMap2) -> {
                                        innerMap1.putAll(innerMap2);
                                        return innerMap1;
                                    })
                            );
                            return map1;
                        }
                ));
    }

    private static <T> Map<String, Map<String, Map<String, Object>>> convertAndTag(String tag, Map<String, Map<String, T>> source) {
        return Objects.nonNull(source) ? source.entrySet().stream()
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        outerEntry -> outerEntry.getValue().entrySet().stream()
                                .collect(Collectors.toMap(
                                        Map.Entry::getKey,
                                        innerEntry -> {
                                            Map<String, Object> result = new HashMap<>();
                                            result.put(tag, innerEntry.getValue());
                                            return result;
                                        }
                                ))
                )) : new HashMap<>();
    }

    public static class MonitorGatheringFiles {

        private MonitorGatheringFiles() {}

        @Getter
        private static final Map<String, Map<String, List<String>>> monitorGatheringFiles = new ConcurrentHashMap<>();

        public static void removeMonitorFile(String gatherNode, String gatherDevice, String filename) {
            Optional.of(monitorGatheringFiles)
                    .map(m1 -> m1.get(gatherNode))
                    .map(m2 -> m2.get(gatherDevice))
                    .ifPresent(set -> set.remove(filename));
        }

        public static void removeMonitorByGatherDevice(String gatherNode, String gatherDevice) {
            Optional.of(monitorGatheringFiles)
                    .map(m1 -> m1.get(gatherNode))
                    .ifPresent(m2 -> m2.remove(gatherDevice));
        }

        public static void addMonitorFile(String gatherNode, String gatherDevice, String filename) {
            monitorGatheringFiles.computeIfAbsent(gatherNode, k -> new ConcurrentHashMap<>()).computeIfAbsent(gatherDevice, f -> new CopyOnWriteArrayList<>()).add(filename);
        }

        public static void removeMonitorByGatherNode(String gatherNode) {
            monitorGatheringFiles.remove(gatherNode);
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

        public static Map<String, Map<String, Map<String, List<String>>>> getMonitorQueueFiles() {
            return DataGatherFactory.queueFiles();
        }

        public static Map<String, Map<String, Map<String, Integer>>> getMonitorQueueSize() {
            return DataGatherFactory.queueSize();
        }

    }

    public static class MonitorGatherFinishFiles {
        private MonitorGatherFinishFiles() {}

        private static final Map<String, Map<String, BlockingQueueWithDiscard>> monitorFinishedFiles = new ConcurrentHashMap<>();

        public static void addMonitorFile(String gatherNode, String gatherDevice, String filename) {
            monitorFinishedFiles.computeIfAbsent(gatherNode, k -> new ConcurrentHashMap<>())
                    .computeIfAbsent(gatherDevice, f -> new BlockingQueueWithDiscard(Constants.MONITOR_FINISHED_FILE_QUEUE_SIZE))
                    .add(filename);
        }

        public static Map<String, Map<String, Map<String, Object>>> getFinishedFiles() {
            return monitorFinishedFiles.entrySet().stream()
                    .collect(Collectors.toMap(
                            Map.Entry::getKey,
                            outerEntry -> outerEntry.getValue().entrySet().stream()
                                    .collect(Collectors.toMap(
                                            Map.Entry::getKey,
                                            innerEntry -> Map.of(
                                                    "finished total count", innerEntry.getValue().total(),
                                                    String.format("finished files (last: %s)", Constants.MONITOR_FINISHED_FILE_QUEUE_SIZE), innerEntry.getValue().elements()
                                            )
                                    ))
                    ));
        }
    }

    public static class BlockingQueueWithDiscard {

        private final ArrayBlockingQueue<String> queue;
        private final AtomicLong count = new AtomicLong(0);

        public BlockingQueueWithDiscard(int capacity) {
            queue = new ArrayBlockingQueue<>(capacity);
        }

        public void add(String item) {
            if (queue.remainingCapacity() == 0) {
                queue.poll();
            }
            boolean isOffered = queue.offer(item);
            if (isOffered) {
                count.incrementAndGet();
            }
        }

        public Long total() {
            return count.get();
        }

        public List<String> elements() {
            return Arrays.stream(queue.toArray())
                    .filter(Objects::nonNull)
                    .map(String::valueOf)
                    .toList();
        }
    }

}
