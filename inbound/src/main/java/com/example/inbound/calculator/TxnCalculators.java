package com.example.inbound.calculator;

import com.example.core.calculator.Calculator;
import com.example.core.calculator.CalculatorContext;

public class TxnCalculators {

    public static Calculator<TxCalculatorStg1.Request, String> transactionId(){
        return new Calculator<TxCalculatorStg1.Request, String>() {
            @Override
            public String apply(CalculatorContext<TxCalculatorStg1.Request> ctx) {
                return ctx.getInput().financeTransaction().getTransactionId();
            }
        };
    }
}
