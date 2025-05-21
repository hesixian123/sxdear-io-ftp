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
import java.util.stream.Collectors;

@Getter
@Setter
@ToString
public class FilterProperties {
    private FileType fileType;
    private List<PathMatcher> filenameRegexes;
    private Long fileSize;
    private LocalDateTime time;

    public FilterProperties filenameRegexes(String... filenameRegexes) {
        this.filenameRegexes = ArrayUtils.isNotEmpty(filenameRegexes) ?
                Arrays.stream(filenameRegexes).map(regex -> FileSystems.getDefault().getPathMatcher(String.format("glob:%s", regex))).collect(Collectors.toList()) :
                Collections.emptyList();
        return this;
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
