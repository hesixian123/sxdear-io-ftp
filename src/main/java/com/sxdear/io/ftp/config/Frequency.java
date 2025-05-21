package com.sxdear.io.ftp.config;

import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

import java.util.concurrent.TimeUnit;


@Getter
@Setter
@ToString
public class Frequency {
    private Integer time;
    private TimeUnit unit;
    private String cron;

    public Frequency time(Integer time) {
        this.time = time;
        return this;
    }

    public Frequency unit(TimeUnit unit) {
        this.unit = unit;
        return this;
    }

    public Frequency cron(String cron) {
        this.cron = cron;
        return this;
    }
}
