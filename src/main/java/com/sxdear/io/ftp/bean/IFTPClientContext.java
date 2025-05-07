package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.domain.FtpClientProperties;
import org.apache.commons.pool2.BasePooledObjectFactory;
import org.apache.commons.pool2.DestroyMode;
import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;

import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class IFTPClientContext {

    private static final Map<String, GenericObjectPool<IFTPClient>> FTP_CLIENT_FACTORY_POOLS = new ConcurrentHashMap<>();
    private static final GenericObjectPoolConfig<IFTPClient> defaultPoolConfig;

    static {
        defaultPoolConfig = new GenericObjectPoolConfig<>();
        defaultPoolConfig.setMaxIdle(5);            // 最大空闲连接数
        defaultPoolConfig.setMinIdle(0);            // 最小空闲连接数, 允许完全释放闲置连接
        defaultPoolConfig.setMaxTotal(5);           // 最大活跃连接数
        defaultPoolConfig.setTestOnBorrow(true);    // 借用时是否验证
        defaultPoolConfig.setTestOnReturn(true);    // 启用归还时验证
        defaultPoolConfig.setTestWhileIdle(true);   // 空闲时是否验证对象
        defaultPoolConfig.setTimeBetweenEvictionRuns(Duration.ofSeconds(30));   // 空闲检测周期
        defaultPoolConfig.setMinEvictableIdleTime(Duration.ofSeconds(120));      // （硬性阈值）最小空闲销毁时间，超时连接会被回收
        defaultPoolConfig.setSoftMinEvictableIdleTime(Duration.ofSeconds(30));  // （软性阈值）最小空闲销毁时间‌，空闲时间超过此值但池中对象数 ≤ minIdle 时，‌不会强制销毁‌
        defaultPoolConfig.setMaxWait(Duration.ofSeconds(15));   // 获取对象的最大等待时间
        defaultPoolConfig.setBlockWhenExhausted(true);  // 池耗尽时是否阻塞
    }

    public static GenericObjectPool<IFTPClient> ftpClientPoolFactory(FtpClientProperties properties, GenericObjectPoolConfig<IFTPClient> poolConfig) {
        return FTP_CLIENT_FACTORY_POOLS.computeIfAbsent(String.format("%s:%s", properties.getAddress(), properties.getPort()), host ->
                new GenericObjectPool<>(new BasePooledObjectFactory<>() {

                    @Override
                    public void destroyObject(PooledObject<IFTPClient> p, DestroyMode destroyMode) throws Exception {
                        IFTPClient client = p.getObject();
                        try {
                            if (client.isConnected()) {
                                client.logout();
                            }
                        } finally {
                            client.disconnect();
                        }
                    }

                    @Override
                    public IFTPClient create() throws Exception {
                        IFTPClient client = new IFTPClient();
                        client.connect(host);
                        client.login(properties.getUsername(), properties.getPassword());
                        client.setFileType(IFTPClient.BINARY_FILE_TYPE);
                        client.setControlEncoding(properties.getEncoding());
                        client.enterLocalPassiveMode();
                        client.setBufferSize(1024 * 1024);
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
                            return client.sendNoOp();
                        } catch (IOException e) {
                            return false;
                        }
                    }
                }, poolConfig)
        );
    }

    public static GenericObjectPool<IFTPClient> ftpClientPoolFactory(FtpClientProperties properties) {
        return ftpClientPoolFactory(properties, defaultPoolConfig);
    }

}
