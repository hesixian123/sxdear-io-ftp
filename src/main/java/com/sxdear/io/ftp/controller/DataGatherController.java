package com.sxdear.io.ftp.controller;

import com.sxdear.io.ftp.bean.DataGatherMonitor;
import com.sxdear.io.ftp.config.DataGatherProperties;
import com.sxdear.io.ftp.config.FtpClientProperties;
import com.sxdear.io.ftp.remote.DataGatherJobParam;
import com.sxdear.io.ftp.service.DataGatherService;
import lombok.Getter;
import lombok.Setter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

@RestController
@RequestMapping(value = "/data/gather")
public class DataGatherController {

    private DataGatherService dataGatherService;

    @Autowired
    public void setDataGatherService(DataGatherService dataGatherService) {
        this.dataGatherService = dataGatherService;
    }

    @PostMapping(value = "/web/test")
    public void dataGatherTest(@RequestBody DataGatherWrapper dataGather) {
        dataGatherService.dataGather(dataGather.getDataGatherProperties(), dataGather.getFtpClientProperties(), dataGather.getJobParam());
    }

//    @CrossOrigin
//    @GetMapping(value = "/monitor/flux", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
//    public Flux<DataGatherMonitor.GatherMonitorInfo> monitorByFlux() {
//        return Flux.interval(Duration.ofSeconds(1)).map(l -> DataGatherMonitor.gatherMonitor());
//    }

    @GetMapping(value = "/monitor/flux", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public ResponseEntity<Flux<DataGatherMonitor.GatherMonitorInfo>> monitorByFlux() {
        return ResponseEntity.ok()
                .contentType(new MediaType(MediaType.TEXT_EVENT_STREAM, StandardCharsets.UTF_8))
                .header("Vary", "Origin, Access-Control-Request-Method, Access-Control-Request-Headers")
                .header("Access-Control-Allow-Origin", "*")
                .body(
                        Flux.interval(Duration.ofSeconds(1)).map(l -> DataGatherMonitor.gatherMonitor())
                );
    }

    @GetMapping(value = "/monitor")
    public DataGatherMonitor.GatherMonitorInfo monitor() {
        return DataGatherMonitor.gatherMonitor();
    }

    @Getter
    @Setter
    public static class DataGatherWrapper {
        private DataGatherProperties dataGatherProperties;
        private FtpClientProperties ftpClientProperties;
        private DataGatherJobParam jobParam;
    }
}
