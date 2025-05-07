package com.sxdear.io.ftp;

import com.sxdear.io.ftp.bean.IFTPClient;
import com.sxdear.io.ftp.bean.IFTPClientContext;
import com.sxdear.io.ftp.bean.IMinioClient;
import com.sxdear.io.ftp.domain.FtpClientProperties;
import io.minio.*;
import io.minio.http.Method;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.net.ftp.FTPFile;
import org.apache.commons.pool2.impl.GenericObjectPool;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class Demo {

    private static final String IP = "43.139.38.23";
    private static final int PORT = 21;
    private static final String USERNAME = "hsx";
    private static final String PASSWORD = "123456Hsx.";

    private static final String BASE_PATH = "/home/";

    private static final String DOWNLOAD_PATH = "C:\\Users\\Administrator\\Desktop\\download\\";
    private static final String LOCAL_UPLOAD_FILE_PATH = "C:\\Users\\Administrator\\Desktop\\abcd.txt";

    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern("yyyyMMddHHmmss");

    public static void test() throws Exception {
        FtpClientProperties ftpClientProperties = new FtpClientProperties();
        ftpClientProperties.setAddress(IP);
        ftpClientProperties.setPort(PORT);
        ftpClientProperties.setUsername(USERNAME);
        ftpClientProperties.setPassword(PASSWORD);
        ftpClientProperties.setEncoding(StandardCharsets.ISO_8859_1.name());
        ftpClientProperties.setMode(FtpClientProperties.Mode.PASV);

        GenericObjectPool<IFTPClient> ftpClientPoolFactory = IFTPClientContext.ftpClientPoolFactory(ftpClientProperties);
        IFTPClient client = ftpClientPoolFactory.borrowObject();

//        FTPClient client = new FTPClient();
//        client.connect(IP, PORT);
//        client.login(USERNAME, PASSWORD);
//        client.setFileType(FTPClient.BINARY_FILE_TYPE);
//        client.setControlEncoding(String.valueOf(StandardCharsets.UTF_8));
//        client.enterLocalPassiveMode();
//        boolean completion = FTPReply.isPositiveCompletion(client.getReplyCode());
//        System.out.println("是否连接：" + completion);

        // 获取指定目录文件列表
        client.changeWorkingDirectory("/home");
        FTPFile[] files = client.listFiles();
        System.out.println("文件数："+files.length);
        for (FTPFile file : files) {
            if (file.isFile()) {
                System.out.println("文件："+file.getName());
            }
            if (file.isDirectory()) {
                System.out.println("目录:"+file.getName());
            }
        }

        // 下载文件
        Set<String> filenames = Arrays.stream(files).filter(FTPFile::isFile).map(FTPFile::getName).collect(Collectors.toSet());
        for (String filename : filenames) {
            String remotePath = BASE_PATH + filename;
            try(BufferedOutputStream bufferedOutputStream = new BufferedOutputStream(Files.newOutputStream(Paths.get(DOWNLOAD_PATH + filename)))) {
//                boolean isSuccess = client.retrieveFile(encodePath(remotePath), bufferedOutputStream);
                System.out.println("下载："+filename);
                client.downloadFile(remotePath, bufferedOutputStream);
//                boolean isSuccess = client.downloadPartFile(encodePath(remotePath), bufferedOutputStream);
//                if (isSuccess) {
//                    System.out.println("下载成功：" + filename);
//                } else {
//                    System.err.println("下载失败：" + filename +"，code = " + client.getReplyCode() + ", cause = " + client.getReplyString());
//                }

            }
        }

        // 上传文件到指定目录
        String uploadFileName = "abcd.txt";
        String newFilePath = LocalDateTime.now().format(DATE_FORMATTER);
        String[] dirs = newFilePath.split("/");
        for (String dir : dirs) {
            if (StringUtils.isNotBlank(dir)) {
                if (!client.changeWorkingDirectory(dir)) {
                    if (client.makeDirectory(dir)) {
                        client.changeWorkingDirectory(dir);
                    } else {
                        System.err.println("目录创建失败："+ dir + ", cause = " + client.getReplyString());
                    }
                }
            }
        }

        String filePath = BASE_PATH + newFilePath + "/" + uploadFileName;
        try (BufferedInputStream bufferedInputStream = new BufferedInputStream(Files.newInputStream(Paths.get(LOCAL_UPLOAD_FILE_PATH)))) {
            boolean isStore = client.storeFile(encodePath(filePath), bufferedInputStream);
            if (isStore) {
                System.out.println("上传成功：" + filePath);
            } else {
                System.err.println("上传失败：" + filePath +"，code = " + client.getReplyCode() + ", cause = " + client.getReplyString());
            }
        }


        // 移动文件到指定目录
        String moveSourceFilePath = BASE_PATH + "source/" + "新文件 2.json";
        String moveTargetFilePath = BASE_PATH + "target/" + newFilePath + "新文件 2.json";
        boolean isRename = client.rename(encodePath(moveSourceFilePath), encodePath(moveTargetFilePath));
        if (isRename) {
            System.out.println("移动文件成功：" + moveSourceFilePath + "，target = " + moveTargetFilePath);
        } else {
            System.err.println("移动文件失败：" + moveSourceFilePath +"，code = " + client.getReplyCode() + ", cause = " + client.getReplyString());
        }


        // 拷贝文件到指定目录
        String copySourceFilePath = BASE_PATH + "source/" + "新文件 3.json";
        String copyTargetFilePath = BASE_PATH + "target/" + "新文件 3.json";
        try (ByteArrayOutputStream memory = new ByteArrayOutputStream()){
            try (BufferedOutputStream bufferedOutputStream = new BufferedOutputStream(memory)){
                boolean isDownload = client.retrieveFile(encodePath(copySourceFilePath), bufferedOutputStream);
                if (isDownload) {
                    System.out.println("拷贝 - 下载文件成功：" + copySourceFilePath);
                } else {
                    System.err.println("拷贝 - 下载文件失败：" + copySourceFilePath +"，code = " + client.getReplyCode() + ", cause = " + client.getReplyString());
                }
            }

            try (BufferedInputStream bufferedInputStream = new BufferedInputStream(new ByteArrayInputStream(memory.toByteArray()))){
                boolean isUpload = client.storeFile(encodePath(copyTargetFilePath), bufferedInputStream);
                if (isUpload) {
                    System.out.println("拷贝 - 上传文件成功：" + copyTargetFilePath);
                } else {
                    System.err.println("拷贝 - 上传文件失败：" + copyTargetFilePath +"，code = " + client.getReplyCode() + ", cause = " + client.getReplyString());
                }
            }
        }

        IMinioClient minioClient = new IMinioClient("http://43.139.38.23:9000", "SQ0NBWr2wDNkwnP79C4u", "0Dvh69zjkRAkXePifb14Vb6ir2SK21oSVDfB2SaF", "hsx-minio");

        // 上传文件到 minio
        boolean isChangeSource = client.changeWorkingDirectory(BASE_PATH + "source/");
        String uploadSourceFilePath = BASE_PATH + "source/" + "新文件 3.json";
        if (isChangeSource) {
            try (ByteArrayOutputStream memory = new ByteArrayOutputStream()){
                try (BufferedOutputStream bufferedOutputStream = new BufferedOutputStream(memory)){
                    boolean isDownload = client.retrieveFile(encodePath(uploadSourceFilePath), bufferedOutputStream);
                    if (isDownload) {
                        System.out.println("minio - 下载文件成功：" + uploadSourceFilePath);
                    } else {
                        System.err.println("minio - 下载文件失败：" + uploadSourceFilePath +"，code = " + client.getReplyCode() + ", cause = " + client.getReplyString());
                    }
                }

                try (BufferedInputStream bufferedInputStream = new BufferedInputStream(new ByteArrayInputStream(memory.toByteArray()))){
//                    String uploadMinioPath = uploadMinio(uploadSourceFilePath, bufferedInputStream);
                    String uploadMinioPath = minioClient.multipartUpload(uploadSourceFilePath, bufferedInputStream);
                    System.out.println(uploadMinioPath);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }

            }
        }

        // 从 minio 下载文件到本地
        String minioFilePath = BASE_PATH + "source/" + "新文件 3.json";
        Path downloadPath = Path.of(DOWNLOAD_PATH, Paths.get(minioFilePath).getFileName().toString());
        try {
//            downloadMinio(downloadMinioFilePath);
//            minioClient.download(minioFilePath, downloadPath.toString());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }





        if (client.isConnected()) {
            client.logout();
            client.disconnect();
        }
        System.out.println("关闭连接");
    }

    private static String encodePath(String filePath) {
        return new String(filePath.getBytes(StandardCharsets.UTF_8), StandardCharsets.ISO_8859_1);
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

    private static void downloadMinio(String path) throws Exception {
        try (
            MinioClient minioClient = MinioClient.builder().endpoint("http://43.139.38.23:9000")
                    .credentials("SQ0NBWr2wDNkwnP79C4u", "0Dvh69zjkRAkXePifb14Vb6ir2SK21oSVDfB2SaF")
                    .build();
            GetObjectResponse object = minioClient.getObject(
                    GetObjectArgs.builder()
                            .bucket("hsx-minio")
                            .object(path)
                            .build()
            );
            BufferedInputStream bufferedInputStream = new BufferedInputStream(object)
        ){
            Path downloadPath = Path.of(DOWNLOAD_PATH, Paths.get(path).getFileName().toString());
            Files.copy(bufferedInputStream, downloadPath, StandardCopyOption.REPLACE_EXISTING);
            System.out.println("文件下载成功。path = " + downloadPath);
        }

    }
}
