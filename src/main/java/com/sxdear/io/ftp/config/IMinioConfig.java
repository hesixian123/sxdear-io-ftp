package com.sxdear.io.ftp.config;

import com.sxdear.io.ftp.bean.IMinioClient;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.ThreadPoolExecutor;

@Configuration
public class IMinioConfig {

    @Bean
    public IMinioClient minioClient(IMinioProperties iMinioProperties, @Qualifier(value = "minioDispatcherThreadPool") ThreadPoolExecutor minioDispatcherThreadPool) {
        return new IMinioClient(iMinioProperties, minioDispatcherThreadPool);
    }
}
