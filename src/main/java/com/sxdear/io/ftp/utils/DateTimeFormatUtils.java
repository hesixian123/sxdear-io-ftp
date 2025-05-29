package com.sxdear.io.ftp.utils;

import java.time.Duration;
import java.time.LocalDateTime;

public class DateTimeFormatUtils {
    public static String formatRunningTime(LocalDateTime start, LocalDateTime end) {
        Duration duration = Duration.between(start, end);
        long days = duration.toDays();
        long hours = duration.toHours() % 24;
        long minutes = duration.toMinutes() % 60;
        long seconds = duration.getSeconds() % 60;
        return String.format("%d天%d小时%d分钟%d秒", days, hours, minutes, seconds);
    }
}
