package com.example.core.model;

import com.example.core.common.Status;
import lombok.Getter;
import lombok.Setter;
import org.apache.flink.api.java.utils.ParameterTool;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Getter
@Setter
public class JobExecution {

    private String jobName;
    private LocalDateTime jobStartTime;
    private LocalDateTime jobEndTime;
    private ParameterTool parameterTool;
    private Status status;
    private Map<String, Object> context;

    public JobExecution(String jobName, ParameterTool parameterTool) {
        this.jobName = jobName;
        this.parameterTool = parameterTool;
        this.context = new ConcurrentHashMap<>();;
    }
}
