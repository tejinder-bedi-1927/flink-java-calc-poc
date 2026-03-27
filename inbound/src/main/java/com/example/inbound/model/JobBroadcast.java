package com.example.inbound.model;

import lombok.Getter;
import lombok.Setter;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.java.utils.ParameterTool;

import java.util.Map;

@Getter
@Setter
public class JobBroadcast extends ExecutionConfig.GlobalJobParameters {
    private ParameterTool parameterTool;
    private Map<String, ExecutionGroup> executionGroupByFileName;
}
