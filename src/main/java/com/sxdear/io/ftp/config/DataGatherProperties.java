package com.sxdear.io.ftp.config;

import com.sxdear.io.ftp.enums.DuplicateFilePolicy;
import com.sxdear.io.ftp.enums.OriginFilePolicy;
import com.sxdear.io.ftp.enums.ScheduleType;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;


@Getter
@Setter
@ToString
public class DataGatherProperties {
    private Boolean enabled;
    private ScheduleType scheduleType;
    private Frequency frequency;
    private String path;
    private String[] filenameRegexes;
    private DuplicateFilePolicy duplicateFilePolicy;
    private OriginFilePolicy originFilePolicy;
    private String backFilePath;

    public void setFilenameRegexes(String... filenameRegexes) {
        this.filenameRegexes = filenameRegexes;
    }
}
