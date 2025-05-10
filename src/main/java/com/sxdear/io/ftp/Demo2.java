package com.sxdear.io.ftp;

import com.sxdear.io.ftp.bean.*;
import com.sxdear.io.ftp.domain.FtpClientProperties;
import com.sxdear.io.ftp.utils.FileUtils;
import io.minio.GetPresignedObjectUrlArgs;
import io.minio.MinioClient;
import io.minio.ObjectWriteResponse;
import io.minio.PutObjectArgs;
import io.minio.http.Method;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.net.ftp.FTPFile;
import org.apache.commons.net.ftp.FTPReply;
import org.apache.commons.pool2.impl.DefaultPooledObjectInfo;
import org.apache.commons.pool2.impl.GenericObjectPool;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.*;
import java.util.stream.Collectors;

public class Demo2 {

    private static final String IP = "43.139.38.23";
    private static final int PORT = 21;
    private static final String USERNAME = "hsx";
    private static final String PASSWORD = "123456Hsx.";

    private static final String BASE_PATH = "/home/2025/05/10/20250510/";

    private static final String DOWNLOAD_PATH = "C:\\Users\\19740\\Desktop\\download\\";

    private static final ScheduledExecutorService minorSchedule = Executors.newScheduledThreadPool(1);
    private static final ScheduledExecutorService majorSchedule = Executors.newScheduledThreadPool(1);

    private static final ScheduledExecutorService logSchedule = Executors.newScheduledThreadPool(1);

    private static final ExecutorService demon = Executors.newFixedThreadPool(3);

    public static void test() throws Exception {
        FtpClientProperties ftpClientProperties = new FtpClientProperties();
        ftpClientProperties.setAddress(IP);
        ftpClientProperties.setPort(PORT);
        ftpClientProperties.setUsername(USERNAME);
        ftpClientProperties.setPassword(PASSWORD);
        ftpClientProperties.setEncoding(StandardCharsets.ISO_8859_1.name());
        ftpClientProperties.setMode(FtpClientProperties.Mode.PASV);

        GenericObjectPool<IFTPClient> ftpClientPoolFactory = IFTPClientContext.ftpClientPoolFactory(ftpClientProperties);
        IFTPClient ftpClient = ftpClientPoolFactory.borrowObject();
        ftpClientPoolFactory.use(ftpClient);
        boolean completion = FTPReply.isPositiveCompletion(ftpClient.getReplyCode());
        System.out.println("是否连接：" + completion);
        System.out.println("对象名称：" + ftpClient);

        ftpClient.changeWorkingDirectory(BASE_PATH);

        FTPFile[] files = ftpClient.listFiles();
        System.out.println("文件数："+files.length);
        for (FTPFile file : files) {
            if (file.isFile()) {
                System.out.println("文件："+file.getName() + " " + FileUtils.bytesToMB(file.getSize()) + "mb");
            }
            if (file.isDirectory()) {
                System.out.println("目录:"+file.getName());
            }
        }

        IMinioClient minioClient = new IMinioClient("http://43.139.38.23:9000", "SQ0NBWr2wDNkwnP79C4u", "0Dvh69zjkRAkXePifb14Vb6ir2SK21oSVDfB2SaF", "hsx-minio");


        Set<String> majorFilenameSet = Set.of("mqtt-jmeter-master.zip", "nacos-server-2.1.2.zip", "房屋装修意见第三版.docx"); // 大文件 "nacos-server-2.1.2.zip", "房屋装修意见第三版.docx" ,
        Set<String> minorFilenameSet = Set.of("MQTT 主题模型.md", "scenario_rule.sql", "telepresence-restart.bat"); // 小文件
        Set<String> filenameSet = Set.of(); // 小文件
        Set<FTPFile> ftpFiles = Arrays.stream(files).filter(FTPFile::isFile).collect(Collectors.toSet());
//        for (FTPFile file : ftpFiles) {
//            if (filenameSet.contains(file.getName())) {
//                String remotePath = BASE_PATH + file.getName();
//                DataGatherJob dataGatherJob = new DataGatherJob(ftpClient, minioClient, file, System.currentTimeMillis());
//                dataGatherJob.minor(remotePath, remotePath);
//                dataGatherJob.major(remotePath, DOWNLOAD_PATH, remotePath);
//            }
//        }

        demon.execute(
                () -> {
                    minorSchedule.scheduleAtFixedRate(
                            () -> {
                                for (FTPFile file : ftpFiles) {
                                    if (minorFilenameSet.contains(file.getName())) {
                                        String remotePath = BASE_PATH + file.getName();
                                        DataGatherManager.GatherPolicy.MINOR.put(
                                                new JobInfo().ip(IP).port(PORT).downloadPath(remotePath).uploadPath(remotePath).file(file)
                                        );
                                    }
                                }
                            }, 1,10, TimeUnit.SECONDS
                    );
                }
        );

        demon.execute(
                () -> {
                    majorSchedule.scheduleAtFixedRate(
                            () -> {
                                for (FTPFile file : ftpFiles) {
                                    if (majorFilenameSet.contains(file.getName())) {
                                        String remotePath = BASE_PATH + file.getName();
                                        DataGatherManager.GatherPolicy.MAJOR.put(
                                                new JobInfo().ip(IP).port(PORT).downloadPath(remotePath).uploadPath(remotePath).file(file)
                                        );
                                    }
                                }
                            },1,60, TimeUnit.SECONDS
                    );
                }
        );

        demon.execute(
                () -> {
                    logSchedule.scheduleAtFixedRate(
                            () -> {
                                System.out.printf("Minor queue size = %s\n", DataGatherManager.minorQueueSize());
                                System.out.printf("Major queue size = %s\n", DataGatherManager.majorQueueSize());
                                System.out.printf("Dead letter queue size = %s\n", DataGatherManager.deadLetterQueueSize());
                            }, 1,5, TimeUnit.SECONDS
                    );
                }
        );





        ftpClientPoolFactory.returnObject(ftpClient);
    }






    private static String uploadMinio(String path, InputStream inputStream) throws Exception {
        try (
                MinioClient minioClient = MinioClient.builder().endpoint("http://43.139.38.23:9000")
                        .credentials("SQ0NBWr2wDNkwnP79C4u", "0Dvh69zjkRAkXePifb14Vb6ir2SK21oSVDfB2SaF")
                        .build()
        ){
            MessageDigest digest = MessageDigest.getInstance("MD5");
            DigestInputStream digestInputStream = new DigestInputStream(inputStream, digest);
            String contentType = Files.probeContentType(Path.of(path));
            ObjectWriteResponse objectWriteResponse = minioClient.putObject(
                    PutObjectArgs.builder()
                            .bucket("hsx-minio")
                            .object(path)
                            .stream(digestInputStream, digestInputStream.available(), -1)
                            .contentType(StringUtils.isNotBlank(contentType) ? String.format("%s; charset=utf-8", contentType) : "application/octet-stream")
                            .build()
            );

            System.out.println("上传 minio 成功：path = " + objectWriteResponse.object() + ", md5 = " + objectWriteResponse.etag());

            String md5Hex = Hex.encodeHexString(digest.digest()).toLowerCase();
            String minioMd5 = objectWriteResponse.etag();
            if (!md5Hex.equals(minioMd5)) {
                throw new RuntimeException("文件损坏: 本地 MD5=" + md5Hex + ", MinIO ETag=" + minioMd5);
            }

            return minioClient.getPresignedObjectUrl(
                    GetPresignedObjectUrlArgs.builder()
                            .method(Method.GET)
                            .bucket("hsx-minio")
                            .object(objectWriteResponse.object())
                            .expiry(7, TimeUnit.DAYS)
//                            .extraQueryParams(Map.of(
//                                    "response-content-disposition", "attachment; filename*=UTF-8''" + URLEncoder.encode("新文件 3.json", StandardCharsets.UTF_8)
//                            ))
                            .build()
            );
        }
    }
}
