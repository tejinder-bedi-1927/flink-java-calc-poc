package com.example.core.exception;

public class ExecutionException extends RuntimeException {
    public ExecutionException(String s, Exception e) {
        super(s, e);
    }

    public ExecutionException(String s) {
        super(s);
    }
}
