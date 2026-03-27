package com.example.inbound.util;

import com.example.core.common.RunType;
import com.example.core.model.JobExecution;
import com.example.inbound.common.InboundConstants;
import com.example.inbound.model.ExecutionGroup;
import com.example.inbound.model.InputDataFileGroup;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.java.utils.ParameterTool;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Map;
import java.util.stream.Collectors;

import static java.nio.file.Files.isReadable;
import static java.nio.file.Files.list;
import static java.nio.file.Paths.get;

public class FinanceInboundUtil {
    public static void validateJobParams(JobExecution execution) {
        ParameterTool params = execution.getParameterTool();
        if (StringUtils.isBlank(params.get(InboundConstants.ARG_RUN_TYPE))) {
            throw new IllegalArgumentException("Missing required parameter: run Type");
        }

        if (RunType.findByCode(params.get(InboundConstants.ARG_RUN_TYPE)) == null) {
            throw new IllegalArgumentException("Invalid Run Type " + params.get(InboundConstants.ARG_RUN_TYPE));
        }
        if (StringUtils.isBlank(params.get(InboundConstants.ARG_REPORTING_PERIOD))) {
            throw new IllegalArgumentException("Missing required parameter: reporting period");
        }

        if (RunType.findByCode(params.get(InboundConstants.ARG_RUN_TYPE)) == null) {
            throw new IllegalArgumentException("Invalid Run Type " + params.get(InboundConstants.ARG_REPORTING_PERIOD));
        }
    }

    public static Map<String, Path> getAvailableTrlFilesForReportingPeriod(String dataFilesInputPath, JobExecution jobExecution) throws IOException {
        String reportingPeriod = jobExecution.getParameterTool().get(InboundConstants.ARG_REPORTING_PERIOD);
      return  list(get(dataFilesInputPath))
                .filter(filePath -> isReadable(filePath) && filePath.getFileName().toString().contains(reportingPeriod) && filePath.getFileName().toString().contains(".trl"))
                .collect(Collectors.toMap(filePath -> filePath.getFileName().toString(), Path::toAbsolutePath));
    }

    public static void validateInputDataAvailability(String executionGroupName, Collection<InputDataFileGroup> inputDataFileGroups){
        inputDataFileGroups.forEach(group -> {
            if(group.getTransactionFilePath() == null || !Files.exists(group.getTransactionFilePath())){
                throw new IllegalArgumentException("Input Transaction file is not available for execution group: " + executionGroupName);
            }
             if(group.getBalanceFilePath() == null || !Files.exists(group.getBalanceFilePath())){
                throw new IllegalArgumentException("Input Balance file is not available for execution group: " + executionGroupName);
            }
        });
    }

    public static  Map<String, Map<String, Map<String, Path>>> generateMappingForLayoutNameToAvailableFilesAndExecutionGroups(Map<String, ExecutionGroup> executionGroupByFileName, Map<String, Path> availableFileNameToPathMapping) {
        return executionGroupByFileName.values().stream()
                .filter(execGroup -> availableFileNameToPathMapping.keySet().stream()
                        .anyMatch( filename -> filename.startsWith(execGroup.getFileName())))
                .collect(Collectors.groupingBy(
                        ExecutionGroup::getExecutionGroup,
                        Collectors.groupingBy(
                                ExecutionGroup::getProcessor,
                                Collectors.mapping(
                                        execGroup -> {
                                            // Find the first matching file path for this execution group
                                            Path matchingPath = availableFileNameToPathMapping.entrySet().stream()
                                                    .filter( entry -> entry.getKey().startsWith(execGroup.getFileName()))
                                                    .map(Map.Entry::getValue)
                                                    .findFirst()
                                                    .orElse(null);
                                            return Map.entry(execGroup.getFileName(), matchingPath);
                                        },
                                        Collectors.toMap(
                                                Map.Entry::getKey,     // executionGroup filename as key
                                                Map.Entry::getValue,   // path as value
                                                (Path existing, Path replacement) -> existing // handle duplicates by keeping existing
                                        )
                                )
                        )
                ));
    }
}
