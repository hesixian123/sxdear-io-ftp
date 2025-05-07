package com.sxdear.io.ftp.utils;

import java.time.LocalDateTime;
import java.util.regex.Pattern;

public class FileUtils {

    private static final Pattern PATTERN = Pattern.compile("\\{(yyyy|MM|dd|HH|mm|ss)}");

    public static String formatPath(String path, LocalDateTime dateTime) {
        return PATTERN.matcher(path).replaceAll(match -> switch (match.group(1)) {
            case "yyyy" -> String.format("%04d", dateTime.getYear());
            case "MM" -> String.format("%02d", dateTime.getMonthValue());
            case "dd" -> String.format("%02d", dateTime.getDayOfMonth());
            case "HH" -> String.format("%02d", dateTime.getHour());
            case "mm" -> String.format("%02d", dateTime.getMinute());
            case "ss" -> String.format("%02d", dateTime.getSecond());
            default -> match.group();
        });
    }

}
