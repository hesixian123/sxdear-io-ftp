package com.sxdear.io.ftp.bean;

import com.sxdear.io.ftp.config.IMinioProperties;
import com.sxdear.io.ftp.config.ObjectPoolProperties;
import com.sxdear.io.ftp.exceptions.IFTPException;
import io.minio.errors.InsufficientDataException;
import io.minio.errors.InternalException;
import io.minio.errors.XmlParserException;
import io.minio.messages.Bucket;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.pool2.BasePooledObjectFactory;
import org.apache.commons.pool2.DestroyMode;
import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.apache.commons.pool2.impl.DefaultPooledObjectInfo;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadPoolExecutor;

@Slf4j
@Component
public class IMinioClientContext {

    private static GenericObjectPool<IMinioClient> MINIO_CLIENT_POOL;
    private static GenericObjectPoolConfig<IMinioClient> defaultPoolConfig;
    private static ThreadPoolExecutor minioDispatcherThreadPool;

    public IMinioClientContext(IMinioProperties iMinioProperties, ObjectPoolProperties objectPoolProperties, @Qualifier(value = "minioDispatcherThreadPool") ThreadPoolExecutor minioDispatcherThreadPool) {
        synchronized (this) {
            defaultPoolConfig = new GenericObjectPoolConfig<>();
            defaultPoolConfig.setMaxIdle(objectPoolProperties.getMaxIdle());
            defaultPoolConfig.setMinIdle(objectPoolProperties.getMinIdle());
            defaultPoolConfig.setMaxTotal(objectPoolProperties.getMaxTotal());
            defaultPoolConfig.setTestOnBorrow(true);
            defaultPoolConfig.setTestOnReturn(true);
            defaultPoolConfig.setTestWhileIdle(true);
            defaultPoolConfig.setTimeBetweenEvictionRuns(Duration.ofSeconds(30));
            defaultPoolConfig.setMinEvictableIdleTime(Duration.ofSeconds(120));
            defaultPoolConfig.setSoftMinEvictableIdleTime(Duration.ofSeconds(30));
            defaultPoolConfig.setMaxWait(objectPoolProperties.getMaxWait());
            defaultPoolConfig.setBlockWhenExhausted(true);


            MINIO_CLIENT_POOL = initPool(iMinioProperties);
            IMinioClientContext.minioDispatcherThreadPool = minioDispatcherThreadPool;

            Runtime.getRuntime().addShutdownHook(
                    new Thread(
                            MINIO_CLIENT_POOL::close
                    )
            );

        }
    }

    public static GenericObjectPool<IMinioClient> getMinioClientPools() {
        return MINIO_CLIENT_POOL;
    }



    private static GenericObjectPool<IMinioClient> initPool(IMinioProperties iMinioProperties) {
        return new GenericObjectPool<>(new BasePooledObjectFactory<>() {


            @Override
            public void destroyObject(PooledObject<IMinioClient> p, DestroyMode destroyMode) throws Exception {
                p.getObject().close();
            }

            @Override
            public IMinioClient create() {
                return new IMinioClient(iMinioProperties, minioDispatcherThreadPool);
            }

            @Override
            public PooledObject<IMinioClient> wrap(IMinioClient obj) {
                return new DefaultPooledObject<>(obj);
            }

            @Override
            public boolean validateObject(PooledObject<IMinioClient> p) {
                try {
                    List<Bucket> buckets = p.getObject().listBuckets().get();
                    return CollectionUtils.isNotEmpty(buckets);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.error("IMinio client context validate interrupt.", e);
                    return Boolean.FALSE;
                } catch (ExecutionException
                         | InsufficientDataException
                         | InternalException
                         | InvalidKeyException
                         | IOException
                         | NoSuchAlgorithmException
                         | XmlParserException e
                ) {
                    throw new IFTPException(e);
                }
            }
        }, defaultPoolConfig);
    }

    public static IMinioClient getIMinioClient() {
        try {
            return MINIO_CLIENT_POOL.borrowObject();
        } catch (Exception e) {
            throw new IFTPException("The minio connection cannot be obtained", e);
        }
    }

    @FunctionalInterface
    public interface IOStream<T> {

        T apply(IMinioClient client) throws IOException;
    }

    @FunctionalInterface
    public interface IOFunction {

        void accept(IMinioClient client) throws IOException;
    }

    public static <T> T minioClientPoolStream(IOStream<T> stream) {
        try {
            IMinioClient client = MINIO_CLIENT_POOL.borrowObject();
            MINIO_CLIENT_POOL.use(client);
            return doMinioClientPoolStream(stream, client);
        } catch (Exception e) {
            throw new IFTPException(e);
        }
    }

    public static void minioClientPoolFunction(IOFunction function) {
        try {
            IMinioClient client = MINIO_CLIENT_POOL.borrowObject();
            MINIO_CLIENT_POOL.use(client);
            doMinioClientPoolFunction(function, client);
        } catch (Exception e) {
            throw new IFTPException(e);
        }
    }

    private static <T> T doMinioClientPoolStream(IOStream<T> stream, IMinioClient client) throws Exception {
        try {
            return stream.apply(client);
        } catch (Exception e) {
            if (Objects.nonNull(client)) {
                MINIO_CLIENT_POOL.invalidateObject(client);
            }
            throw new IFTPException(e);
        } finally {
            if (Objects.nonNull(client)) {
                Optional<DefaultPooledObjectInfo> clientOptional = MINIO_CLIENT_POOL.listAllObjects().stream().filter(objectInfo -> StringUtils.equals(objectInfo.getPooledObjectToString(), client.toString())).findAny();
                if (clientOptional.isPresent()) {
                    MINIO_CLIENT_POOL.returnObject(client);
                }
            }
        }
    }

    private static void doMinioClientPoolFunction(IOFunction function, IMinioClient client) throws Exception {
        try {
            function.accept(client);
        } catch (Exception e) {
            if (Objects.nonNull(client)) {
                MINIO_CLIENT_POOL.invalidateObject(client);
            }
            throw new IFTPException(e);
        } finally {
            if (Objects.nonNull(client)) {
                Optional<DefaultPooledObjectInfo> clientOptional = MINIO_CLIENT_POOL.listAllObjects().stream().filter(objectInfo -> StringUtils.equals(objectInfo.getPooledObjectToString(), client.toString())).findAny();
                if (clientOptional.isPresent()) {
                    MINIO_CLIENT_POOL.returnObject(client);
                }
            }
        }
    }
}
