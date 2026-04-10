package com.example.inbound.job;

import com.example.DataLoadService;
import com.example.core.api.Job;
import com.example.core.common.RunType;
import com.example.core.common.Status;
import com.example.core.model.JobExecution;
import com.example.core.util.SpringEnvUtil;
import com.example.inbound.model.ExecutionGroup;
import com.example.inbound.model.JobBroadcast;
import com.example.inbound.processor.BaseProcessor;
import com.example.inbound.util.FinanceInboundUtil;
import com.fasterxml.jackson.core.type.TypeReference;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static com.example.core.common.Constants.JOB_EXECUTION_HOLDER;
import static com.example.core.common.RunType.findByCode;
import static com.example.core.util.JsonUtil.fromJsonFile;
import static com.example.inbound.common.InboundConstants.*;
import static com.example.inbound.util.FinanceInboundUtil.generateMappingForLayoutNameToAvailableFilesAndExecutionGroups;
import static com.example.inbound.util.FinanceInboundUtil.getAvailableTrlFilesForReportingPeriod;
import static java.util.stream.Collectors.toMap;

@Slf4j
@Component(FinanceInbound.JOB_NAME)
public class FinanceInbound implements Job {
    public static final String JOB_NAME = "FinanceInbound";

    @Autowired
    StreamExecutionEnvironment flinkStreamExecutionEnvironment;

    @Autowired
    Map<String, BaseProcessor> processorMap;

    @Autowired
    SpringEnvUtil envUtil;

    @Autowired
    DataLoadService dataLoadService;


    @Override
    public Status doExecute(JobExecution execution) {

        try {
            FinanceInboundUtil.validateJobParams(execution);
            Map<String, ExecutionGroup> executionGroupByFileName = getExecutionGroupsForTheRun(execution);

            JOB_EXECUTION_HOLDER.get().getContext().put(EXECUTION_CONTEXT_CONFIG_KEY_EXECUTION_GROUPS, executionGroupByFileName);

            JobBroadcast jobBroadcast = new JobBroadcast();
            jobBroadcast.setExecutionGroupByFileName(executionGroupByFileName);
            jobBroadcast.setParameterTool(execution.getParameterTool());
            flinkStreamExecutionEnvironment.getConfig().setGlobalJobParameters(jobBroadcast);

            Map<String, Path> availableFileNameToPathMapping = getAvailableTrlFilesForReportingPeriod(envUtil.getProperty(INPUT_DATA_FILE_PATH_KEY), execution);

            Map<String, Map<String, Map<String, Path>>> executionGroupToProcessorFilesMap = generateMappingForLayoutNameToAvailableFilesAndExecutionGroups(executionGroupByFileName, availableFileNameToPathMapping);

            executionGroupToProcessorFilesMap.forEach((executionGroupName, processorFilesMap) -> {
                processorFilesMap.forEach((layoutName, filesMap) -> {
                    processorMap.get(layoutName).apply(buildRequestForProcessor(executionGroupName, execution, filesMap));
                });
            });

            flinkStreamExecutionEnvironment.execute(JOB_NAME);
            return Status.SUCCEED;
        } catch (Exception e) {
            e.printStackTrace();
            return Status.FAILED;

        }
    }

    private BaseProcessor.Request buildRequestForProcessor(String executionGroupName, JobExecution execution, Map<String, Path> filesMap) {
        return new BaseProcessor.Request(
                RunType.findByCode(execution.getParameterTool().get(ARG_RUN_TYPE)),
                execution.getParameterTool().get(ARG_REPORTING_PERIOD),
                executionGroupName,
                filesMap
        );
    }


    private Map<String, ExecutionGroup> getExecutionGroupsForTheRun(JobExecution execution) throws IOException {

        ParameterTool params = execution.getParameterTool();
        RunType runType = findByCode(params.get(ARG_RUN_TYPE));
        final List<ExecutionGroup> executionGroupDetails = fromJsonFile(EXECUTION_GROUP_FILE_CONFIG, new TypeReference<>() {
        });

        Map<String, ExecutionGroup> map =
                executionGroupDetails
                        .stream().filter(executionGroupDetail -> executionGroupDetail
                                .getRunTypeSet().contains(runType)).collect(toMap(ExecutionGroup::getFileName,
                                executionGroupDetail -> executionGroupDetail));
        if (map.isEmpty()) {
            throw new IllegalArgumentException("No execution groups found in the configuration file: " + EXECUTION_GROUP_FILE_CONFIG);
        } else {
            log.info("size of execution groups: {}", map.size());
        }
        return map;
    }
}
