package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.config.FtpClientProperties;
import com.sxdear.io.ftp.config.IFTPProperties;
import com.sxdear.io.ftp.config.ObjectPoolProperties;
import com.sxdear.io.ftp.exceptions.IFTPException;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.net.ProtocolCommandEvent;
import org.apache.commons.net.ProtocolCommandListener;
import org.apache.commons.net.ftp.FTP;
import org.apache.commons.net.ftp.FTPClient;
import org.apache.commons.net.ftp.FTPClientConfig;
import org.apache.commons.pool2.BasePooledObjectFactory;
import org.apache.commons.pool2.DestroyMode;
import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.apache.commons.pool2.impl.DefaultPooledObjectInfo;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadPoolExecutor;

@Slf4j
@Component
public class IFTPClientContext {

    private static final Map<String, GenericObjectPool<IFTPClient>> FTP_CLIENT_FACTORY_POOLS = new ConcurrentHashMap<>();
    private static final Map<String, FtpClientProperties> FTP_CLIENT_PROPERTIES = new ConcurrentHashMap<>();
    private static ThreadPoolExecutor filePartThreadPool;
    private static GenericObjectPoolConfig<IFTPClient> defaultPoolConfig;
    private static ThreadPoolExecutor completableFutureThreadPool;
    private static IFTPProperties ftpProperties;
    private static Integer bufferSize;

    public static Map<String, GenericObjectPool<IFTPClient>> getFtpClientFactoryPools() {
        return FTP_CLIENT_FACTORY_POOLS;
    }

    public IFTPClientContext(ThreadPoolExecutor filePartThreadPool, ThreadPoolExecutor completableFutureThreadPool, IFTPProperties ftpProperties, ObjectPoolProperties objectPoolProperties) {
        synchronized (this) {
            IFTPClientContext.filePartThreadPool = filePartThreadPool;
            IFTPClientContext.completableFutureThreadPool = completableFutureThreadPool;
            IFTPClientContext.ftpProperties = ftpProperties;
            IFTPClientContext.bufferSize = ftpProperties.getBufferSize().intValue();

            defaultPoolConfig = new GenericObjectPoolConfig<>();
            defaultPoolConfig.setMaxIdle(objectPoolProperties.getMaxIdle());        // 最大对象数量（包括活跃和空闲对象）
            defaultPoolConfig.setMinIdle(objectPoolProperties.getMinIdle());        // 空闲对象的最大数量，超出部分会被销毁
            defaultPoolConfig.setMaxTotal(objectPoolProperties.getMaxTotal());      // 空闲对象的最小数量，默认值0
            defaultPoolConfig.setTestOnBorrow(false);                               // 借出对象时是否验证其有效性
            defaultPoolConfig.setTestOnReturn(false);                               // 归还对象时是否验证其有效性
            defaultPoolConfig.setTestWhileIdle(true);                               // 空闲时是否定期验证对象有效性
            defaultPoolConfig.setTimeBetweenEvictionRuns(Duration.ofSeconds(30));   // 空闲对象清理任务的执行间隔
            defaultPoolConfig.setMinEvictableIdleTime(Duration.ofSeconds(120));     // 对象空闲超过该时间会被强制销毁
            defaultPoolConfig.setSoftMinEvictableIdleTime(Duration.ofSeconds(30));  // 对象空闲超过该时间会被销毁，空闲对象数超过 minIdle 时生效
            defaultPoolConfig.setMaxWait(objectPoolProperties.getMaxWait());        // 获取对象的最大等待时间
            defaultPoolConfig.setBlockWhenExhausted(true);                          // 当池耗尽时是否阻塞请求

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

    }

    public static GenericObjectPool<IFTPClient> ftpClientPoolStream(FtpClientProperties ftpClientProperties, GenericObjectPoolConfig<IFTPClient> poolConfig) {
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
                        } catch (IOException e) {
                            log.error("The network is busy. cause: {}", e.getMessage());
                        } finally {
                            client.disconnect();
                        }
                    }

                    @Override
                    public IFTPClient create() throws Exception {
                        IFTPClient client = new IFTPClient(properties, filePartThreadPool, completableFutureThreadPool);
                        ftpClientConfig(client, properties);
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

    public static void ftpClientConfig(FTPClient client, FtpClientProperties clientProperties) throws IOException {
        client.setDefaultTimeout(Math.toIntExact(ftpProperties.getConnectTimeout().toMillis()));    // 设置控制通道和数据通道的默认超时阈值（毫秒）
        client.setConnectTimeout(Math.toIntExact(ftpProperties.getConnectTimeout().toMillis()));    // 指定建立TCP连接时的超时时间
        client.setDataTimeout(ftpProperties.getReadTimeout());                                      // 数据通道传输时的每次I/O阻塞超时
        client.setReceieveDataSocketBufferSize(bufferSize);                                         // 数据通道接收缓冲区大小（字节）
        client.setSendDataSocketBufferSize(bufferSize);                                             // 数据通道发送缓冲区大小
        client.setBufferSize(bufferSize);                                                           // 通道的缓冲区大小
        client.setSendBufferSize(bufferSize);                                                       //
        client.setReceiveBufferSize(bufferSize);
        client.configure(new FTPClientConfig(FTPClientConfig.SYST_UNIX));

        client.connect(clientProperties.getAddress(), clientProperties.getPort());
        client.login(clientProperties.getUsername(), clientProperties.getPassword());

        client.setControlEncoding(clientProperties.getEncoding());
        client.enterLocalPassiveMode();
        client.setFileType(FTP.BINARY_FILE_TYPE);
        client.setRemoteVerificationEnabled(true);
        client.setKeepAlive(true);
        client.setSoTimeout(Math.toIntExact(ftpProperties.getConnectTimeout().toMillis()));         // 覆盖控制通道的读取超时设置
        client.setControlKeepAliveTimeout(Duration.ofSeconds(60));
        client.setControlKeepAliveReplyTimeout(Duration.ofSeconds(5));
        client.setActivePortRange(30000, 35000);
        client.setActiveExternalIPAddress("127.0.0.1");

        client.addProtocolCommandListener(
                new ProtocolCommandListener() {

                    @Override
                    public void protocolCommandSent(ProtocolCommandEvent event) {
                        log.debug("[DEBUG] Protocol command sent: {}", event.getMessage());
                    }

                    @Override
                    public void protocolReplyReceived(ProtocolCommandEvent event) {
                        log.debug("[DEBUG] Protocol reply received: {}", event.getMessage());
                    }
                }
        );
    }

    public static GenericObjectPool<IFTPClient> ftpClientPoolStream(FtpClientProperties properties) {
        return ftpClientPoolStream(properties, defaultPoolConfig);
    }

    @FunctionalInterface
    public interface IOStream<T> {

        T apply(IFTPClient client) throws IOException;
    }

    @FunctionalInterface
    public interface IOFunction {

        void accept(IFTPClient client) throws IOException;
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

    public static Boolean remove(String key) {
        try {
            GenericObjectPool<IFTPClient> pool = FTP_CLIENT_FACTORY_POOLS.remove(key);
            if (Objects.nonNull(pool)) {
                pool.close();
                FTP_CLIENT_PROPERTIES.remove(key);
            }
            return Boolean.TRUE;
        } catch (Exception e) {
            throw new IFTPException(e);
        }
    }

}
