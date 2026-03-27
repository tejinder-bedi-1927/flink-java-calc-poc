package com.example.core.api;

import java.util.function.Function;

public interface Processor<I, O> extends Function<I, O> {
    O process(I input) throws Exception;

    @Override
    default O apply(I input) {
        try {
            return process(input);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
