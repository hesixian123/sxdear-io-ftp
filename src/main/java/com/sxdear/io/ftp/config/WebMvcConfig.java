package com.sxdear.io.ftp.config;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.web.servlet.config.annotation.AsyncSupportConfigurer;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration
public class WebMvcConfig implements WebMvcConfigurer {

    private ThreadPoolTaskExecutor fluxPool;

    @Autowired
    public void setFluxPool(@Qualifier(value = "fluxPool") ThreadPoolTaskExecutor fluxPool) {
        this.fluxPool = fluxPool;
    }

    @Override
    public void configureAsyncSupport(AsyncSupportConfigurer configurer) {
        configurer.setTaskExecutor(fluxPool);
    }
}
