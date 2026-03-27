package com.example.inbound.processor;

import com.example.core.common.RunType;
import com.example.core.common.Status;

import java.nio.file.Path;
import java.util.Map;
import java.util.function.Function;

public abstract class BaseProcessor implements Function<BaseProcessor.Request, BaseProcessor.Response> {
    public record Request(RunType runType, String reportingPeriod, String executionGroupName, Map<String, Path> filePaths ){}
    public record Response(Status overallStatus){}
}
