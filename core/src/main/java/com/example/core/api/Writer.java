package com.example.core.api;

import java.util.function.Function;

public interface Writer<I, O> extends Function<I, O> {

    O write(I input) throws Exception;

    @Override
    default O apply(I input) {
        try {
            return write(input);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
