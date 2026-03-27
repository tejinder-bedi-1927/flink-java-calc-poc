package com.example.core.util;

import com.example.core.api.Job;
import com.example.core.common.Constants;
import com.example.core.common.Literals;
import com.example.core.model.JobExecution;
import com.fasterxml.jackson.core.type.TypeReference;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.cli.MissingArgumentException;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.java.utils.ParameterTool;
import org.springframework.beans.BeansException;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.Map;

@Component
@Slf4j
public class JobUtil implements ApplicationContextAware {
    ApplicationContext context;

    @Override
    public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
        this.context = applicationContext;
    }

    public void run(String... arguments) throws Exception {
        String input = arguments[0];
        JobExecution jobExecution = null;
        if (StringUtils.isBlank(input) || StringUtils.countMatches(input.trim(), Literals.COLON) != 1) {
            throw new MissingArgumentException("Invalid Number of Arguments Provided ModuleName: Parameters");
        }
        final String[] jobArgs = input.split(Literals.COLON);
        if (jobArgs.length != 2 || StringUtils.isAnyEmpty(jobArgs[0], jobArgs[1])) {
            throw new IllegalArgumentException("Invalid Arguments Provided: " + Arrays.toString(jobArgs));
        }
        final String jobName = jobArgs[0];
        final String jobParams = jobArgs[1];
        final byte[] jobParamsBytes = Base64.getDecoder()
                .decode(jobParams);
        final String jobParamsString = new String(jobParamsBytes, StandardCharsets.UTF_8);
        final Map<String, String> jobParameters = Constants.JSON_OBJECT_MAPPER.readValue(jobParamsString,
                new TypeReference<Map<String, String>>() {
                });

        run(jobName, jobParameters);
    }

    public void run(String jobName, Map<String, String> jobParameters) throws Exception {
        if (StringUtils.isBlank(jobName) || !context.containsBean(jobName)) {
            throw new IllegalArgumentException("Invalid Job Name Provided: " + jobName);
        }
        final Job job = ((Job) context.getBean(jobName));
        final JobExecution jobExecution = new JobExecution(jobName, ParameterTool.fromMap(jobParameters));
        job.execute(jobExecution);
    }
}
