package com.example.inbound.calculator;

import com.example.common.entity.input.FinanceBalance;
import com.example.common.output.Balance;
import com.example.common.output.Transaction;
import com.example.common.refdata.ReferenceDataUtil;
import com.example.core.calculator.Calculator;
import com.example.core.calculator.CalculatorContext;
import com.example.core.calculator.CalculatorEngine;
import com.example.inbound.model.JobBroadcast;

import java.util.HashMap;
import java.util.Map;

public class BalCalculatorStg1 {

    public record Request(FinanceBalance financeBalance, Transaction transaction,
                          ReferenceDataUtil referenceDataUtil, JobBroadcast jobBroadcast) {
    }

    private CalculatorEngine<Request, Balance> engine = null;

    public BalCalculatorStg1() {
        Map<String, Calculator<?, ?>> balRegistry = new HashMap<>();
        balRegistry.put(Balance.Fields.transactionId.name(),
                new Calculator<Request, String>() {
                    @Override
                    public String apply(CalculatorContext<Request> ctx) {
                        return ctx.getInput().financeBalance().getTransactionId();
                    }
                }
        );
        engine = new CalculatorEngine<>(Request.class, Balance.class, balRegistry);
    }

    public Balance calculate(Request request, Balance balance) { return engine.compute(request, balance); }
}
