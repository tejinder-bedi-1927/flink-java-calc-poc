package com.example.core;

import com.example.core.util.JobUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.ComponentScan;

@SpringBootApplication
@Slf4j
@EnableConfigurationProperties
@ComponentScan({"com.example"})
public class Application {
    public static void main(String[] args) throws Exception {

        ApplicationContext context = SpringApplication.run(Application.class, args);
        JobUtil jobUtil = context.getBean(JobUtil.class);
        jobUtil.run(args);
//        SpringApplication.run(Application.class, args);
    }
}
