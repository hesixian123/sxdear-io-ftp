package com.sxdear.io.ftp;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import java.io.IOException;

@SpringBootApplication
public class SxdearIoFtpApplication {

    public static void main(String[] args) throws IOException {
        SpringApplication.run(SxdearIoFtpApplication.class, args);
        Demo.test();
    }

}
