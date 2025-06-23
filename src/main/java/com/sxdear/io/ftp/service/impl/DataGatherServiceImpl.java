package com.sxdear.io.ftp.service.impl;


import com.sxdear.io.ftp.bean.*;
import com.sxdear.io.ftp.config.*;
import com.sxdear.io.ftp.constants.Constants;
import com.sxdear.io.ftp.enums.DuplicateFilePolicy;
import com.sxdear.io.ftp.enums.SystemType;
import com.sxdear.io.ftp.exceptions.IFTPException;
import com.sxdear.io.ftp.interceptors.FileInterceptor;
import com.sxdear.io.ftp.interceptors.FilterProperties;
import com.sxdear.io.ftp.remote.DataGatherJobParam;
import com.sxdear.io.ftp.service.DataGatherService;
import com.sxdear.io.ftp.service.impl.supers.DataGatherServiceDependencyAutowire;
import com.sxdear.io.ftp.utils.CronUtils;
import com.sxdear.io.ftp.utils.FileUtils;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.io.FilenameUtils;
import org.apache.commons.net.ftp.FTPFile;
import org.apache.commons.text.StringSubstitutor;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.SessionCallback;
import org.springframework.lang.NonNull;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Slf4j
@Service
public class DataGatherServiceImpl extends DataGatherServiceDependencyAutowire implements DataGatherService {



    @Override
    public void dataGather(DataGatherProperties dataGatherProperties, FtpClientProperties ftpClientProperties, DataGatherJobParam jobParam) {
        if (Objects.nonNull(ftpCommonProperties)) {
            ftpClientProperties.setCommonProperties(ftpCommonProperties);
            String gatherDevice = String.format("%s|%s", jobParam.getProductKey(), jobParam.getDeviceKey());
            String gatherNode = Constants.gatherNode(ftpClientProperties.getAddress(), ftpClientProperties.getPort());
            if (Boolean.TRUE.equals(dataGatherProperties.getEnabled()) && Boolean.TRUE.equals(ftpClientProperties.getEnabled())) {
                log.info("Data gather starting. gather node = {}, gather device = {}", gatherNode, gatherDevice);
                AsyncExecutorHandler.execute(
                        () -> doDataGather(dataGatherProperties, ftpClientProperties, jobParam, gatherNode, gatherDevice)
                );
                log.info("Data gather being async execute or already finished. gather node = {}, gather device = {}", gatherNode, gatherDevice);
            } else {
                log.warn("Data gather is disabled. gather device = {}", gatherDevice);
            }
        } else {
            throw new IFTPException("Ftp common property not loaded.");
        }

    }



    private void doDataGather(DataGatherProperties dataGatherProperties, FtpClientProperties ftpClientProperties, DataGatherJobParam jobParam, String gatherNode, String gatherDevice) {
        LocalDateTime now = LocalDateTime.now();
        IFTPClientContext.ftpClientPoolFunction(ftpClientProperties,
                ftpClient -> {
                    String filenameKey = formatKey(jobParam.getProductKey(), jobParam.getDeviceKey());
                    String scannerFilePath = FileUtils.formatPath(dataGatherProperties.getPath(), now);

                    Long period = switch (dataGatherProperties.getScheduleType()) {
                        case NORMAL -> computeNormalPeriod(dataGatherProperties.getFrequency().getTime(), dataGatherProperties.getFrequency().getUnit(), now);
                        case PROFESSIONAL -> computeProfessionalPeriod(dataGatherProperties.getFrequency().getCron(), now);
                    };

                    ftpClient.changeAbsolutePath(FileUtils.pathTransform(Path.of(scannerFilePath), ftpClient.getHostType()));
                    Set<String> cacheFilenames = stringRedisTemplate.opsForSet().members(filenameKey);
                    List<FTPFile> files = filterFileInterceptor(ftpClient, scannerFilePath, dataGatherProperties, cacheFilenames);
                    log.info("[{}] -> file size = {}", gatherDevice, files.size());
                    for (FTPFile file : files) {
                        boolean isGathers = CollectionUtils.isNotEmpty(cacheFilenames) ? cacheFilenames.contains(file.getName()) : Boolean.FALSE; // 是否已采集过
                        boolean isRenamePolicy = Objects.equals(dataGatherProperties.getDuplicateFilePolicy(), DuplicateFilePolicy.RENAME);

                        DataGatherFactory.GatherPolicy gatherPolicy = file.getSize() > ftpCommonProperties.getMinorMajorThreshold() ?
                                DataGatherFactory.GatherPolicy.MAJOR :
                                DataGatherFactory.GatherPolicy.MINOR;

                        String downloadPath = FileUtils.pathTransform(
                                Path.of(scannerFilePath, file.getName()),
                                ftpClient.getHostType()
                        );

                        String uploadPath = FileUtils.pathTransform(
                                Path.of(
                                        iMinioProperties.getBasePath(),
                                        LocalDate.now().format(Constants.ymd),
                                        jobParam.getProductKey(),
                                        jobParam.getDeviceKey(),
                                        isRenamePolicy && isGathers ?
                                                rename(file.getName(), now) :
                                                file.getName()
                                ),
                                ftpClient.getHostType()
                        );
                        log.debug("[{}] -> gather policy = {}, download path = {}, upload path = {}, size = {}mb", gatherDevice, gatherPolicy, downloadPath, uploadPath, FileUtils.bytesToMB(file.getSize()));
                        gatherFile(
                                gatherPolicy,
                                dataGatherProperties,
                                ftpClientProperties,
                                downloadPath,
                                uploadPath,
                                file,
                                gatherNode,
                                gatherDevice,
                                scannerFilePath,
                                ftpClient.getHostType()
                        );
                    }

                    // 记录到缓存
                    Set<String> filenames = files.stream().map(FTPFile::getName).collect(Collectors.toSet());
                    saveListWithExpire(filenameKey, gatherDevice, filenames, period);
                }
        );

    }

    private static String rename(String filename, LocalDateTime now) {
        return String.format("%s-%s.%s", FilenameUtils.getBaseName(filename), now.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli(), FilenameUtils.getExtension(filename));
    }

    private void gatherFile(
            DataGatherFactory.GatherPolicy gatherPolicy,
            DataGatherProperties dataGatherProperties,
            FtpClientProperties ftpClientProperties,
            String downloadPath,
            String uploadPath,
            FTPFile file,
            String gatherNode,
            String gatherDevice,
            String path,
            SystemType systemType
            ) {
        JobInfo jobInfo = buildJobInfo(ftpClientProperties, downloadPath, uploadPath, file, gatherDevice);
        gatherPolicy.submit(ftpClientProperties, jobInfo);
        jobInfo.getFuture().thenAccept(
                syncFileInfo -> {
                    log.debug("[{}] -> Origin file process. policy = {}, file = {}", gatherDevice, dataGatherProperties.getOriginFilePolicy(), file.getName());
                    originFileProcess(dataGatherProperties, downloadPath, file, gatherDevice, path, syncFileInfo, systemType);
                    clearTempFile(gatherDevice, path, syncFileInfo);
                    log.info("[{}] -> Gather file finished. file = {}", gatherDevice, file.getName());
                    AsyncExecutorHandler.execute(
                            () -> {
                                DataGatherMonitor.MonitorGatheringFiles.removeMonitorFile(gatherNode, gatherDevice, file.getName());
                                DataGatherMonitor.MonitorGatherFinishFiles.addMonitorFile(gatherNode, gatherDevice, file.getName());
                            }
                    );
                }
        );
    }


    private static void clearTempFile(String gatherDevice, String path, SyncFileInfoGather syncFileInfo) {
        if (Objects.nonNull(syncFileInfo.getTempPath())) {
            try {
                Files.delete(syncFileInfo.getTempPath());
                log.debug("[{}] -> Remove temp file. file name = {}", gatherDevice, syncFileInfo.getTempPath());
            } catch (IOException e) {
                log.warn("[{}] -> Temp  file does not exist or is occupied. file name = {}", gatherDevice, path);
            }
        }
    }

    private static void originFileProcess(
            DataGatherProperties dataGatherProperties,
            String downloadPath,
            FTPFile file,
            String gatherDevice,
            String path,
            SyncFileInfoGather syncFileInfo,
            SystemType systemType
    ) {
        Path backPath = Path.of(path, dataGatherProperties.getBackFilePath(), file.getName());
        String targetPath = FileUtils.pathTransform(backPath, systemType);
        String parentPath = FileUtils.pathTransform(backPath.getParent(), systemType);
        syncFileInfo.getFtpClient().changeAbsolutePath(parentPath);
        switch (dataGatherProperties.getOriginFilePolicy()) {
            case COPY -> {
                if (Objects.nonNull(syncFileInfo.getTempPath())) {
                    syncFileInfo.getFtpClient().copyFile(syncFileInfo.getTempPath(), targetPath);
                } else {
                    syncFileInfo.getFtpClient().copyFile(downloadPath, targetPath);
                }
            }
            case MOVE -> syncFileInfo.getFtpClient().moveFile(downloadPath, targetPath);
            case NONE -> {
                // nothing
            }
        }
        log.info("[{}] -> Origin file process finished. policy = {}, file = {}", gatherDevice, dataGatherProperties.getOriginFilePolicy(), file.getName());
    }

    private static List<FTPFile> filterFileInterceptor(IFTPClient ftpClient, String path, DataGatherProperties dataGatherProperties, Set<String> cacheFilenames) {
        return ftpClient.filterSpecifiedFile(
                ftpClient.getSpecifiedDirectoryFiles(path),
                FilterProperties.defaultFilterConfig().filenameRegexes(dataGatherProperties.getFilenameRegexes()),
                (file, properties) -> {
                    boolean isSuperFilter = FileInterceptor.defaultFilter(file, properties);
                    if (isSuperFilter && Objects.equals(dataGatherProperties.getDuplicateFilePolicy(), DuplicateFilePolicy.NONE)) {
                        if (CollectionUtils.isNotEmpty(cacheFilenames)) {
                            boolean isGathers = cacheFilenames.contains(file.getName()); // 是否已同步过
                            return isGathers ? Boolean.FALSE : Boolean.TRUE;
                        }
                        return Boolean.TRUE;
                    }
                    return isSuperFilter;
                }
        );
    }

    private static String formatKey(String productKey, String deviceKey) {
        return StringSubstitutor.replace(Constants.SYNC_FILE_KEY,
                Map.of(
                        "productKey", productKey,
                        "deviceKey", deviceKey
                )
        );
    }

    private void saveListWithExpire(String filenameKey, String gatherDevice, Collection<String> filenames, Long period) {
        if (CollectionUtils.isNotEmpty(filenames) && period > 0) {
            ILock.lock(redissonClient, gatherDevice,
                    () -> stringRedisTemplate.execute(
                            new SessionCallback<List<Object>>() {

                                @Override
                                public <K, V> List<Object> execute(@NonNull RedisOperations<K, V> operations) throws DataAccessException {
                                    operations.multi();
                                    stringRedisTemplate.opsForSet().add(filenameKey, filenames.toArray(String[]::new));
                                    if (ftpCommonProperties.getExpireTimeRate() > 0) {
                                        stringRedisTemplate.expire(filenameKey, (long) Math.ceil(period * ftpCommonProperties.getExpireTimeRate()), TimeUnit.SECONDS);
                                    }
                                    log.debug("Cache gather file name. key = {}, filenames = {}", filenameKey, filenames);
                                    return operations.exec();
                                }
                            }
                    )
            );
        }
    }

    private Long computeNormalPeriod(Integer time, TimeUnit unit, LocalDateTime now) {
        String cron = CronUtils.generateSteppedExpression(time, unit);
        return CronUtils.computePeriod(cron, now);
    }

    private Long computeProfessionalPeriod(String cron, LocalDateTime now) {
        return CronUtils.computePeriod(cron, now);
    }

}
