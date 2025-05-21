package com.sxdear.io.ftp.controller;

import com.sxdear.io.ftp.bean.DataGatherMonitor;
import com.sxdear.io.ftp.config.DataGatherProperties;
import com.sxdear.io.ftp.config.FtpClientProperties;
import com.sxdear.io.ftp.remote.DataGatherJobParam;
import com.sxdear.io.ftp.service.DataGatherService;
import lombok.Getter;
import lombok.Setter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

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

    @GetMapping(value = "/monitor")
    public Object monitor() {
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
