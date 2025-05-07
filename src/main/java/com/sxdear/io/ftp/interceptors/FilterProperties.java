package com.sxdear.io.ftp.interceptors;

import com.sxdear.io.ftp.enums.FileType;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import org.apache.commons.lang3.ArrayUtils;

import java.nio.file.FileSystems;
import java.nio.file.PathMatcher;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

@Getter
@Setter
@ToString
public class FilterProperties {

    /**
     * 文件类型
     */
    private FileType fileType;

    /**
     * 文件后缀通配符
     */
    private List<PathMatcher> filenameRegexes;

    /**
     * 文件大小
     */
    private Long fileSize;

    /**
     * 文件时间戳
     */
    private LocalDateTime time;

    public void setFilenameRegexes(String... filenameRegexes) {
        this.filenameRegexes = ArrayUtils.isNotEmpty(filenameRegexes) ?
                Arrays.stream(filenameRegexes).map(regex -> FileSystems.getDefault().getPathMatcher(String.format("glob:%s", regex))).toList() :
                Collections.emptyList();
    }

    public static FilterProperties defaultFilterConfig() {
        FilterProperties config = new FilterProperties();
        config.fileType = FileType.FILE;
        config.filenameRegexes = List.of();
        config.fileSize = -1L;
        config.time = LocalDateTime.now();
        return config;
    }
}
