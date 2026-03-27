package com.example.core.calculator;

import java.util.function.Function;

@FunctionalInterface
public interface Calculator <I,R> extends Function<CalculatorContext<I>,R> {

    @Override
    R apply(CalculatorContext<I> ctx);
}
