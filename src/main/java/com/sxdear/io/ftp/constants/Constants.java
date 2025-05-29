package com.sxdear.io.ftp.constants;

import com.sxdear.io.ftp.enums.DuplicateFilePolicy;
import com.sxdear.io.ftp.enums.OriginFilePolicy;
import com.sxdear.io.ftp.exceptions.IFTPException;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.FileUtils;

import java.io.File;
import java.io.IOException;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.format.DateTimeFormatter;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.UUID;
import java.util.stream.Stream;

import static java.nio.file.attribute.PosixFilePermission.*;

@Slf4j
public class Constants {

    private Constants() {}

    public static final Integer CORE = Runtime.getRuntime().availableProcessors();

    public static final Integer DEFAULT_THREAD_POOL_SIZE = 1024;

    public static final Boolean DEFAULT_MONITOR_ENABLE = false;

    public static final Duration DEFAULT_INACTIVE_DESTROY_TIME = Duration.ofMinutes(2);

    public static final String FILE_COLLECT_JOB_HANDLER = "FILE_COLLECT_JOB_HANDLER";

    public static final String SYNC_FILE_KEY = "data:gather:${productKey}:${deviceKey}:${configId}:filename";

    public static final DateTimeFormatter ymd = DateTimeFormatter.ofPattern("yyyyMMdd");

    public static final DateTimeFormatter ymd_hms_CHN = DateTimeFormatter.ofPattern("yyyy年MM月dd日 HH时mm分ss秒");

    public static final String DEFAULT_FTP_MINOR_MAJOR_THRESHOLD = "3MB";

    public static final String DEFAULT_FTP_BASE_CHUNK_SIZE = "5MB";

    public static final Integer DEFAULT_FTP_BASE_CHUNK_COUNT = 3;

    public static final Integer DEFAULT_FTP_RETRY_MAX_COUNT = 3;

    public static final String DEFAULT_FTP_BUFFER_SIZE = "64KB";

    public static final Integer DEFAULT_FTP_ACTIVE_MODEL_MIN_PORT = 30000;

    public static final Integer DEFAULT_FTP_ACTIVE_MODEL_MAX_PORT = 30000;

    public static final Integer DEFAULT_FTP_DEAD_RETRY = 3;

    public static final String DEFAULT_FTP_CONNECT_TIMEOUT = "PT10S";

    public static final Double DEFAULT_FTP_EXPIRE_TIME_RATE = 1.5D;

    public static final Double DEFAULT_FTP_EXPIRE_TIME_ALWAYS = -1D;

    public static final String DEFAULT_FTP_READ_TIMEOUT = "PT120S";

    public static final Boolean DEFAULT_FTP_ENABLED = Boolean.FALSE;

    public static final String DEFAULT_FTP_SCANNER_PATH = "/";

    public static final DuplicateFilePolicy DEFAULT_FTP_DUPLICATE_FILE_POLICY = DuplicateFilePolicy.NONE;

    public static final OriginFilePolicy DEFAULT_FTP_ORIGIN_FILE_POLICY = OriginFilePolicy.NONE;

    public static final String DEFAULT_FTP_BAK_FILE_PATH = "bak";

    public static final String DEFAULT_FTP_SERVER_ADDRESS = "127.0.0.1";

    public static final Integer DEFAULT_FTP_SERVER_PORT = 21;

    public static final String DEFAULT_FTP_SERVER_USERNAME = "root";

    public static final String DEFAULT_FTP_SERVER_PASSWORD = "";

    public static final String DEFAULT_FTP_SERVER_ENCODING = "UTF-8";

    public static final String DEFAULT_MINIO_CONNECT_TIMEOUT = "PT10S";

    public static final String DEFAULT_MINIO_READ_TIMEOUT = "PT15S";

    public static final String DEFAULT_MINIO_WRITE_TIMEOUT = "PT15S";

    public static final Integer DEFAULT_MINIO_RETRIES = 5;

    public static final String DEFAULT_MINIO_BASE_CHUNK_SIZE = "5MB";

    public static final Integer DEFAULT_MINIO_MAX_REQUESTS = CORE << 2;

    public static final Integer DEFAULT_MINIO_MAX_REQUESTS_PER_HOST = CORE;

    public static final String DEFAULT_MINIO_PRE_SIGNATURE_URL_EXPIRE_DAYS = "P7D";

    public static final Integer DEFAULT_OBJECT_POOL_MAX_IDLE = 4;

    public static final Integer DEFAULT_OBJECT_POOL_MIN_IDLE = 2;

    public static final Integer DEFAULT_OBJECT_POOL_MAX_TOTAL = CORE * 2;

    public static final String DEFAULT_OBJECT_POOL_MAX_WAIT = "PT15S";

    public static final Path LOCAL_TEMP_PATH;

    public static final Integer MONITOR_FINISHED_FILE_QUEUE_SIZE = 10;

    public static final Duration DEFAULT_RETRYABLE_DELAY_TIME = Duration.ofMinutes(0);

    public static final Duration DEFAULT_RETRYABLE_DELAY_MIN_TIME = Duration.ofMillis(0);

    public static final Duration DEFAULT_RETRYABLE_DELAY_MAX_TIME = Duration.ofSeconds(60);

    public static final Double DEFAULT_RETRYABLE_DELAY_TIME_RATE = 1.0;

    public static class ThreadConstants {

        public static final Integer DEFAULT_MINOR_CORE = 2;

        public static final Integer DEFAULT_MINOR_MAX = 2;

        public static final Integer DEFAULT_MINOR_SIZE = DEFAULT_THREAD_POOL_SIZE * 2;

        public static final Integer DEFAULT_MAJOR_CORE = 1;

        public static final Integer DEFAULT_MAJOR_MAX = 1;

        public static final Integer DEFAULT_MAJOR_SIZE = DEFAULT_THREAD_POOL_SIZE;

        public static final Integer DEFAULT_DEAD_CORE = 1;

        public static final Integer DEFAULT_DEAD_MAX = 1;

        public static final Integer DEFAULT_DEAD_SIZE = DEFAULT_THREAD_POOL_SIZE * 2;

        public static final Integer DEFAULT_DISPATCHER_CORE = CORE / 2;

        public static final Integer DEFAULT_DISPATCHER_MAX = CORE;

        public static final Integer DEFAULT_DISPATCHER_SIZE = DEFAULT_THREAD_POOL_SIZE;
    }

    static {
        try {
            File directory = FileUtils.getTempDirectory();
            LOCAL_TEMP_PATH = Path.of(directory.getAbsolutePath(), "dataGather", UUID.randomUUID().toString());
            FileStore fileStore = Files.getFileStore(Files.createDirectories(LOCAL_TEMP_PATH));
            if (fileStore.supportsFileAttributeView("posix")) {
                Files.setPosixFilePermissions(LOCAL_TEMP_PATH, EnumSet.of(OWNER_READ, OWNER_WRITE, OWNER_EXECUTE));
            }
            log.info("Data gather temp path: {}", LOCAL_TEMP_PATH);
        } catch (IOException e) {
            throw new IFTPException(e);
        }
        Runtime.getRuntime().addShutdownHook(new Thread(
                () -> {
                    try (Stream<Path> walkStream = Files.walk(LOCAL_TEMP_PATH)){
                        walkStream.sorted(Comparator.reverseOrder())
                                .forEach(path -> {
                                    try {
                                        Files.deleteIfExists(path);
                                    } catch (IOException e) {
                                        throw new IFTPException(e);
                                    }
                                });
                    } catch (IOException e) {
                        throw new IFTPException(e);
                    }
                }
        ));
    }

    public static String gatherNode(String address, Integer port) {
        return String.format("%s:%s", address, port);
    }
}
