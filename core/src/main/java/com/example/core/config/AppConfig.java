package com.example.core.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.*;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class AppConfig {
    private static final Map<String, String> FLINK_CONFIG_MAP = new HashMap<>();

    @Bean
    @ConfigurationProperties(prefix = "flink")
    public Map<String, String> flinkConfigMap() {
        return FLINK_CONFIG_MAP;
    }

    @Configuration
    @Profile("default")
    @PropertySource("classpath:application.properties")
    static class DefaultProperties{

    }

    @Configuration
    @Profile("!default")
    @PropertySource({"classpath:application.properties", "classpath:application-${spring.profiles.active}.properties"})
    static class NonDefaultProperties{

    }
}
