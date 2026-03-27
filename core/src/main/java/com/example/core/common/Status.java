package com.example.core.common;

import lombok.AllArgsConstructor;
import lombok.Getter;

@Getter
public enum Status {
    STARTED(false, 2),
    FAILED(true, 1),
    SUCCEED(false, 0),
    SKIPPED(false, 3);

    private final boolean endStatus;
    private final int exitCode;

    Status(boolean endStatus, int exitCode) {
        this.endStatus = endStatus;
        this.exitCode = exitCode;
    }

    public String getMessage(String jobName) {
        final StringBuilder messageBuilder = new StringBuilder("Job ").append(jobName);
        switch (this) {
            case FAILED -> messageBuilder.append(" failed with exit code ").append(exitCode);
            case SUCCEED -> messageBuilder.append(" succeeded with exit code ").append(exitCode);
            case SKIPPED -> messageBuilder.append(" skipped with exit code ").append(exitCode);
            case STARTED -> messageBuilder.append(" started with exit code ").append(exitCode);
            default -> throw new IllegalArgumentException("Unsupported job status: " + this);
        }
        return messageBuilder.toString();
    }
}
