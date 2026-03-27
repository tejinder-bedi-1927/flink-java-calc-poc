package com.example.core.api;

import java.util.function.Function;

public interface Reader<I, O> extends Function<I, O> {

    O read(I input) throws Exception;

    @Override
    default O apply(I input) {
        try {
            return read(input);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
