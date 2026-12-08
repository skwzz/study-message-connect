package com.study.messageconnect.observatory;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableScheduling
@SpringBootApplication
public class ObservatoryServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(ObservatoryServiceApplication.class, args);
    }
}
