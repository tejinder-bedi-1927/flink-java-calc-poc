package com.example.core.api;

import com.example.core.common.Status;
import com.example.core.exception.ExecutionException;
import com.example.core.model.JobExecution;
import com.example.core.model.StepExecution;

import java.time.LocalDateTime;
import java.util.function.Consumer;

public interface Step extends Consumer<JobExecution> {

    default void accept(JobExecution jobExecution) {
        StepExecution execution = new StepExecution(jobExecution);
        execution.setStartTime(LocalDateTime.now());
        execution.setStatus(Status.STARTED);

        try {
            Status status = doExecute(execution);
            execution.setEndTime(LocalDateTime.now());
            execution.setStatus(status);
        } catch (Exception e) {
            execution.setEndTime(LocalDateTime.now());
            execution.setStatus(Status.FAILED);
            throw new ExecutionException(e.getMessage(), e);
        }
    }

    Status doExecute(StepExecution t) throws Exception;
}