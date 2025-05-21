package com.sxdear.io.ftp.interceptors;

import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.net.ftp.FTPFile;

import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.util.List;

public interface FileInterceptor {

    boolean filter(FTPFile file, FilterProperties properties);

    static boolean defaultFilter(FTPFile file, FilterProperties properties) {
        FileFilterChain fileFilterChain = new FileFilterChain();
        fileFilterChain.addFilter((f, p) -> p.getFileType().judge(f))
                .addFilter(
                        (f, p) -> {
                            List<PathMatcher> filenameRegexes = p.getFilenameRegexes();
                            if (CollectionUtils.isNotEmpty(filenameRegexes)) {
                                return filenameRegexes.stream().anyMatch(pathMatcher -> pathMatcher.matches(Path.of(file.getName())));
                            }
                            return Boolean.TRUE;
                        }
                );
        return fileFilterChain.accept(file, properties);
    }
}
