package com.sxdear.io.ftp.enums;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

import java.util.Set;

@Slf4j
@Getter
public enum SystemType {

    UNIX_LINUX("/"),

    WINDOWS("\\\\");

    private final String separator;

    private static final Set<String> UNIX_LINUX_SYSTEM_KEYWORDS = Set.of("unix", "linux");
    private static final Set<String> WINDOWS_SYSTEM_KEYWORDS = Set.of("windows", "microsoft");

    SystemType(String separator) {
        this.separator = separator;
    }

    public static SystemType checkFTPSystemType(String identifier) {
        if (StringUtils.isNotBlank(identifier)) {
            String identifierLowerCase = identifier.toLowerCase();
            if (UNIX_LINUX_SYSTEM_KEYWORDS.stream().anyMatch(identifierLowerCase::contains)) {
                return UNIX_LINUX;
            }
            if (WINDOWS_SYSTEM_KEYWORDS.stream().anyMatch(identifierLowerCase::contains)) {
                return WINDOWS;
            }
        }
        log.warn("System type not supported: {}", identifier);
        return UNIX_LINUX;
    }



}
