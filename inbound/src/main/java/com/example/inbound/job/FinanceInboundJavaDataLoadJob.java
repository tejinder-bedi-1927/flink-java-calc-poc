package com.example.inbound.job;

import com.example.DataLoadService;
import com.example.core.api.Job;
import com.example.core.common.Status;
import com.example.core.model.JobExecution;
import com.example.core.util.SpringEnvUtil;
import com.example.inbound.processor.BaseProcessor;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.stereotype.Component;

import java.util.Map;

@Slf4j
@Component(FinanceInboundJavaDataLoadJob.JOB_NAME)
public class FinanceInboundJavaDataLoadJob implements Job {
    public static final String JOB_NAME = "FinanceInboundJavaDataLoadJob";


    @Autowired
    DataLoadService dataLoadService;

    @Autowired
    ApplicationContext applicationContext;


    @Override
    public Status doExecute(JobExecution execution) {

        try {
            dataLoadService.init();
            return Status.SUCCEED;
        } catch (Exception e) {
            e.printStackTrace();
            return Status.FAILED;
        }
    }
}
