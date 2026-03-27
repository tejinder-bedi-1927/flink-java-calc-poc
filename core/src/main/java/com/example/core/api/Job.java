package com.example.core.api;

import com.example.core.common.Status;
import com.example.core.exception.ExecutionException;
import com.example.core.model.JobExecution;

import java.time.LocalDateTime;

import static com.example.core.common.Constants.JOB_EXECUTION_HOLDER;

public interface Job {
    default void execute(JobExecution execution) {
        JobExecution parentExecution = JOB_EXECUTION_HOLDER.get();
        JOB_EXECUTION_HOLDER.set(execution);
        execution.setJobStartTime(LocalDateTime.now());
        execution.setStatus(Status.STARTED);
        try {
            Status status = doExecute(execution);
            execution.setJobEndTime(LocalDateTime.now());
            execution.setStatus(status);
        } catch (Exception e) {
            execution.setJobEndTime(LocalDateTime.now());
            execution.setStatus(Status.FAILED);
            throw new ExecutionException(e.getMessage(), e);


        } finally {
            execution.getContext().clear();
            if (parentExecution != null) {
                JOB_EXECUTION_HOLDER.set(parentExecution);
            } else {
                JOB_EXECUTION_HOLDER.remove();
            }
        }
    }

    Status doExecute(JobExecution execution);
}
