package com.sxdear.io.ftp;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class SxdearIoFtpApplication {

    public static void main(String[] args) throws Exception {
        SpringApplication.run(SxdearIoFtpApplication.class, args);
        Demo4.test();
    }

}
