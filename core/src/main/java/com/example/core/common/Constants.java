package com.example.core.common;

import com.example.core.model.JobExecution;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

public class Constants {
    public static final ObjectMapper JSON_OBJECT_MAPPER = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    public static final ThreadLocal<JobExecution> JOB_EXECUTION_HOLDER = new InheritableThreadLocal<>();

    public static final String DELIMETER_PIPE = "|";
    public static final String LINE_BREAKER_NEW_LINE = "\n";

}
