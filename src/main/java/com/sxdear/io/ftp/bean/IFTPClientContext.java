package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.domain.FtpClientProperties;
import com.sxdear.io.ftp.exceptions.IFTPException;
import io.netty.util.concurrent.DefaultThreadFactory;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.net.ftp.FTP;
import org.apache.commons.pool2.BasePooledObjectFactory;
import org.apache.commons.pool2.DestroyMode;
import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.PooledObjectState;
import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.apache.commons.pool2.impl.DefaultPooledObjectInfo;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.SocketException;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

public class IFTPClientContext {

    private static final Map<String, GenericObjectPool<IFTPClient>> FTP_CLIENT_FACTORY_POOLS = new ConcurrentHashMap<>();
    private static final Map<String, FtpClientProperties> FTP_CLIENT_PROPERTIES = new ConcurrentHashMap<>();
    private static final GenericObjectPoolConfig<IFTPClient> defaultPoolConfig;
    private static final ThreadPoolExecutor filePartThreadPool = new ThreadPoolExecutor(Runtime.getRuntime().availableProcessors(),
            Runtime.getRuntime().availableProcessors() << 2,
            30, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(2048),
            new DefaultThreadFactory("file-part-thread"),
            new ThreadPoolExecutor.DiscardOldestPolicy()
    );

    private static final ThreadPoolExecutor completableFutureThreadPool = new ThreadPoolExecutor(Runtime.getRuntime().availableProcessors(),
            Runtime.getRuntime().availableProcessors() << 2,
            30, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(2048),
            new DefaultThreadFactory("completable-future-thread"),
            new ThreadPoolExecutor.DiscardOldestPolicy()
    );

    static {
        defaultPoolConfig = new GenericObjectPoolConfig<>();
        defaultPoolConfig.setMaxIdle(5);                                        // 最大空闲连接数
        defaultPoolConfig.setMinIdle(0);                                        // 最小空闲连接数, 允许完全释放闲置连接
        defaultPoolConfig.setMaxTotal(3);                                       // 最大活跃连接数
        defaultPoolConfig.setTestOnBorrow(true);                                // 借用时是否验证
        defaultPoolConfig.setTestOnReturn(true);                                // 启用归还时验证
        defaultPoolConfig.setTestWhileIdle(true);                               // 空闲时是否验证对象
        defaultPoolConfig.setTimeBetweenEvictionRuns(Duration.ofSeconds(30));   // 空闲检测周期
        defaultPoolConfig.setMinEvictableIdleTime(Duration.ofSeconds(120));     // （硬性阈值）最小空闲销毁时间，超时连接会被回收
        defaultPoolConfig.setSoftMinEvictableIdleTime(Duration.ofSeconds(30));  // （软性阈值）最小空闲销毁时间‌，空闲时间超过此值但池中对象数 ≤ minIdle 时，‌不会强制销毁‌
        defaultPoolConfig.setMaxWait(Duration.ofSeconds(60));                   // 获取对象的最大等待时间
        defaultPoolConfig.setBlockWhenExhausted(true);                          // 池耗尽时是否阻塞

        Runtime.getRuntime().addShutdownHook(
                new Thread(
                        () -> {
                            for (GenericObjectPool<IFTPClient> clientPool : FTP_CLIENT_FACTORY_POOLS.values()) {
                                clientPool.close();
                            }
                        }
                )
        );
    }

    public static final AtomicInteger count = new AtomicInteger();
    public static GenericObjectPool<IFTPClient> ftpClientPoolStream(final FtpClientProperties ftpClientProperties, GenericObjectPoolConfig<IFTPClient> poolConfig) {
        final FtpClientProperties properties = FTP_CLIENT_PROPERTIES.compute(String.format("%s:%s", ftpClientProperties.getAddress(), ftpClientProperties.getPort()),
                (host, oldProperties) -> {
                    if (Objects.isNull(oldProperties)) {
                        return ftpClientProperties;
                    } else {
                        if (Objects.equals(ftpClientProperties, oldProperties)) {
                            return oldProperties;
                        } else {
                            FTP_CLIENT_FACTORY_POOLS.remove(host).close();
                            return ftpClientProperties.copyTo(oldProperties);
                        }
                    }
                }
        );
        return FTP_CLIENT_FACTORY_POOLS.computeIfAbsent(String.format("%s:%s", properties.getAddress(), properties.getPort()), host ->
                new GenericObjectPool<>(new BasePooledObjectFactory<>() {

                    @Override
                    public void destroyObject(PooledObject<IFTPClient> p, DestroyMode destroyMode) throws Exception {
                        IFTPClient client = p.getObject();
                        try {
                            if (client.isConnected() && client.isAvailable()) {
                                client.logout();
                            }
                        } finally {
                            client.disconnect();
                        }
                    }

                    @Override
                    public IFTPClient create() throws Exception {
                        IFTPClient client = new IFTPClient(properties, filePartThreadPool, completableFutureThreadPool);
                        client.setReceieveDataSocketBufferSize(256 * 1024);                     // 数据通道底层 Socket 接收缓冲区大小
                        client.setSendDataSocketBufferSize(256 * 1024);                         // 数据通道底层 Socket 发送缓冲区大小

                        client.connect(properties.getAddress(), properties.getPort());          // 连接
                        client.login(properties.getUsername(), properties.getPassword());       // 登录
                        client.setAutodetectUTF8(true);                                         // 自动检测UTF-8编码
                        client.setControlEncoding(properties.getEncoding());        // 设置控制通道字符编码
                        client.setConnectTimeout(3000);                                         // 连接超时（毫秒）
                        client.setDataTimeout(Duration.ofSeconds(15));                          // 数据传输超时

                        client.enterLocalPassiveMode();                                         // 启用被动模式
                        client.setRemoteVerificationEnabled(true);                              // 是否验证远程IP
                        client.setFileType(FTP.BINARY_FILE_TYPE);                               // 二进制模式传输

                        client.setBufferSize(1024 * 1024);                                      // 设置I/O缓冲区大小
                        client.setSendBufferSize(1024 * 1024);                                  // 发送缓冲区大小
                        client.setReceiveBufferSize(1024 * 1024);                               // 接收缓冲区大小

                        client.setKeepAlive(true);                                              // 保持长连接
                        client.setControlKeepAliveTimeout(Duration.ofSeconds(60));              // 控制通道保活时间
                        client.setActivePortRange(30000, 35000);                                // 主动模式高位端口范围，需开放防火墙对应端口
                        client.setActiveExternalIPAddress("127.0.0.1");                         // 主动模式下指定客户端对外公开的 IP 地址
                        count.incrementAndGet();
                        return client;
                    }

                    @Override
                    public PooledObject<IFTPClient> wrap(IFTPClient obj) {
                        return new DefaultPooledObject<>(obj);
                    }

                    @Override
                    public boolean validateObject(PooledObject<IFTPClient> p) {
                        IFTPClient client = p.getObject();
                        try {
                            return client.isConnected() && client.sendNoOp();
                        } catch (IOException e) {
                            return false;
                        }
                    }
                }, poolConfig)
        );
    }

    public static GenericObjectPool<IFTPClient> ftpClientPoolStream(FtpClientProperties properties) {
        return ftpClientPoolStream(properties, defaultPoolConfig);
    }

    public interface IOStream<T> {

        T apply(IFTPClient client) throws Exception;
    }

    public interface IOFunction {

        void accept(IFTPClient client) throws Exception;
    }

    public static <T> T ftpClientPoolStream(FtpClientProperties properties, IOStream<T> stream) {
        GenericObjectPool<IFTPClient> clientPool = IFTPClientContext.ftpClientPoolStream(properties);
        try {
            IFTPClient client = clientPool.borrowObject();
            clientPool.use(client);
            return doFtpClientPoolStream(stream, client, clientPool);
        } catch (Exception e) {
            throw new IFTPException(e);
        }
    }

    public static void ftpClientPoolFunction(FtpClientProperties properties, IOFunction function) {
        GenericObjectPool<IFTPClient> clientPool = IFTPClientContext.ftpClientPoolStream(properties);
        try {
            IFTPClient client = clientPool.borrowObject();
            clientPool.use(client);
            doFtpClientPoolFunction(function, client, clientPool);
        } catch (Exception e) {
            throw new IFTPException(e);
        }
    }

    public static void ftpClientPoolFunction(FtpClientProperties properties, GenericObjectPoolConfig<IFTPClient> poolConfig, IOFunction function) {
        GenericObjectPool<IFTPClient> clientPool = IFTPClientContext.ftpClientPoolStream(properties, poolConfig);
        try {
            IFTPClient client = clientPool.borrowObject();
            clientPool.use(client);
            doFtpClientPoolFunction(function, client, clientPool);
        } catch (Exception e) {
            throw new IFTPException(e);
        }
    }

    private static <T> T doFtpClientPoolStream(IOStream<T> stream, IFTPClient client, GenericObjectPool<IFTPClient> clientPool) throws Exception {
        try {
            return stream.apply(client);
        } catch (Exception e) {
            if (Objects.nonNull(client) && client.isAvailable()) {
                clientPool.invalidateObject(client);
            }
            throw new IFTPException(e);
        } finally {
            if (Objects.nonNull(client)) {
                Optional<DefaultPooledObjectInfo> clientOptional = clientPool.listAllObjects().stream().filter(objectInfo -> StringUtils.equals(objectInfo.getPooledObjectToString(), client.toString())).findAny();
                if (clientOptional.isPresent()) {
                    clientPool.returnObject(client);
                }
            }
        }
    }

    private static void doFtpClientPoolFunction(IOFunction function, IFTPClient client, GenericObjectPool<IFTPClient> clientPool) throws Exception {
        try {
            function.accept(client);
        } catch (Exception e) {
            if (Objects.nonNull(client) && client.isAvailable()) {
                clientPool.invalidateObject(client);
            }
            throw new IFTPException(e);
        } finally {
            if (Objects.nonNull(client)) {
                Optional<DefaultPooledObjectInfo> clientOptional = clientPool.listAllObjects().stream().filter(objectInfo -> StringUtils.equals(objectInfo.getPooledObjectToString(), client.toString())).findAny();
                if (clientOptional.isPresent()) {
                    clientPool.returnObject(client);
                }
            }
        }
    }

    public static Map<String, Map<PooledObjectState, Long>> monitor() {
        return FTP_CLIENT_FACTORY_POOLS.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey,
                pool -> pool.getValue().listAllObjects().stream().collect(Collectors.groupingBy(
                        objectInfo -> {
                            try {
                                Field field = objectInfo.getClass().getDeclaredField("pooledObject");
                                field.setAccessible(true);
                                PooledObject<IFTPClient> object = (PooledObject<IFTPClient>) field.get(objectInfo);
                                object.getObject();
                                return object.getState();
                            } catch (NoSuchFieldException | IllegalArgumentException | IllegalAccessException e) {
                                throw new IFTPException(e);
                            }
                        },
                        Collectors.counting()
                ))
        ));
    }

}
