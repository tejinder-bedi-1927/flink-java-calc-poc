package com.example.core.calculator;

public interface CalculatorContext<I> {

    I getInput();

    <T> T get(String attributeName, Class<T> type);

    <R> R get(Class<? extends Calculator<I, R>> calculatorClass);

}
