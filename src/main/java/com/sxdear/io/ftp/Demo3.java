package com.sxdear.io.ftp;

import com.sxdear.io.ftp.bean.IFTPClient;
import org.apache.commons.pool2.BaseObjectPool;
import org.apache.commons.pool2.BasePooledObjectFactory;
import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;

import java.time.Duration;

public class Demo3 {

    private static final GenericObjectPoolConfig<Object> defaultPoolConfig;

    static {
        defaultPoolConfig = new GenericObjectPoolConfig<>();
        defaultPoolConfig.setMaxIdle(1);                                        // 最大空闲连接数
        defaultPoolConfig.setMinIdle(0);                                        // 最小空闲连接数, 允许完全释放闲置连接
        defaultPoolConfig.setMaxTotal(100);                                       // 最大活跃连接数
        defaultPoolConfig.setTestOnBorrow(true);                                // 借用时是否验证
        defaultPoolConfig.setTestOnReturn(true);                                // 启用归还时验证
        defaultPoolConfig.setTestWhileIdle(true);                               // 空闲时是否验证对象
        defaultPoolConfig.setTimeBetweenEvictionRuns(Duration.ofSeconds(30));   // 空闲检测周期
        defaultPoolConfig.setMinEvictableIdleTime(Duration.ofSeconds(120));     // （硬性阈值）最小空闲销毁时间，超时连接会被回收
        defaultPoolConfig.setSoftMinEvictableIdleTime(Duration.ofSeconds(30));  // （软性阈值）最小空闲销毁时间‌，空闲时间超过此值但池中对象数 ≤ minIdle 时，‌不会强制销毁‌
        defaultPoolConfig.setMaxWait(Duration.ofSeconds(10));                   // 获取对象的最大等待时间
        defaultPoolConfig.setBlockWhenExhausted(true);                          // 池耗尽时是否阻塞
    }

    public static void main(String[] args) throws Exception {
        GenericObjectPool<Object> pool1 = new GenericObjectPool<>(new BasePooledObjectFactory<Object>() {
            @Override
            public Object create() throws Exception {
                return new Object();
            }

            @Override
            public PooledObject<Object> wrap(Object obj) {
                return new DefaultPooledObject<>(obj);
            }
        }, defaultPoolConfig);
        GenericObjectPool<Object> pool2 = new GenericObjectPool<>(new BasePooledObjectFactory<Object>() {
            @Override
            public Object create() throws Exception {
                return new Object();
            }

            @Override
            public PooledObject<Object> wrap(Object obj) {
                return new DefaultPooledObject<>(obj);
            }
        }, defaultPoolConfig);

        Object objFromPool1 = pool1.borrowObject();
        pool2.invalidateObject(objFromPool1); // 抛出异常

    }
}
