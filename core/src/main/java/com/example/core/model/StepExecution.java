package com.example.core.model;

import com.example.core.common.Status;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.Setter;

import java.time.LocalDateTime;

@Getter
@Setter
public class StepExecution {
    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private Status status;
    private JobExecution jobExecution;

    public StepExecution(JobExecution jobExecution) {
        this.jobExecution = jobExecution;
    }


}
