package com.sxdear.io.ftp.utils;

import com.sxdear.io.ftp.enums.SystemType;

import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.regex.Pattern;

public class FileUtils {

    private static final Pattern PATTERN = Pattern.compile("\\{(.*?)}");

    public static String formatPath(String path, LocalDateTime dateTime) {
        return PATTERN.matcher(path).replaceAll(match -> {
            String format = match.group(1);
            return DateTimeFormatter.ofPattern(format).format(dateTime);
        });
    }

    public static double bytesToMB(long bytes) {
        double mb = (double) bytes / (1024 * 1024);
        return Double.parseDouble(String.format("%.2f", mb));
    }

    private static String pathToLinux(Path path) {
        return path.toString().replace("\\", SystemType.UNIX_LINUX.getSeparator());
    }

    private static String pathToWindows(Path path) {
        return path.toString().replace("/", SystemType.WINDOWS.getSeparator());
    }


    public static String pathTransform(Path path, SystemType systemType) {
        return switch (systemType) {
            case UNIX_LINUX -> pathToLinux(path);
            case WINDOWS -> pathToWindows(path);
        };
    }

}
