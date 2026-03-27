package com.example.core.config;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

import java.util.Map;

@Configuration
public class FlinkConfig {


    @Bean
    @Profile("local | test")
    public StreamExecutionEnvironment flinkLocalExecutionEnvironment(Map<String, String> flinkConfig) {
        org.apache.flink.configuration.Configuration configuration = org.apache.flink.configuration.Configuration.fromMap(flinkConfig);
        StreamExecutionEnvironment environment = StreamExecutionEnvironment.createLocalEnvironment(configuration);
        environment.setParallelism(1);
        environment.setMaxParallelism(10);
        environment.setRuntimeMode(RuntimeExecutionMode.BATCH);
        return environment;
    }

    @Bean
    @Profile("remote")
    public StreamExecutionEnvironment flinkRemoteExecutionEnvironment(Map<String, String> flinkConfig) {
        org.apache.flink.configuration.Configuration configuration = org.apache.flink.configuration.Configuration.fromMap(flinkConfig);
        StreamExecutionEnvironment environment = StreamExecutionEnvironment.createRemoteEnvironment(
                flinkConfig.get("job-manager-host"),
                Integer.parseInt(flinkConfig.get("job-manager-port")),
                configuration,
                flinkConfig.get("path-to-jar"));
        environment.setRuntimeMode(RuntimeExecutionMode.BATCH);
        return environment;
    }


    @Bean
    @Profile("!local | !test | !remote")
    public StreamExecutionEnvironment flinkExecutionEnvironment(Map<String, String> flinkConfig) {
        org.apache.flink.configuration.Configuration configuration = org.apache.flink.configuration.Configuration.fromMap(flinkConfig);
        StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        environment.setRuntimeMode(RuntimeExecutionMode.BATCH);
        return environment;
    }

}
