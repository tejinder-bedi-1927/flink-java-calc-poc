package com.example.inbound.calculator;

import com.example.common.entity.input.FinanceBalance;
import com.example.common.entity.input.FinanceTransaction;
import com.example.common.output.Transaction;
import com.example.common.refdata.ReferenceDataUtil;
import com.example.core.calculator.Calculator;
import com.example.core.calculator.CalculatorEngine;
import com.example.inbound.model.JobBroadcast;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class TxCalculatorStg1 {

    public record Request(FinanceTransaction financeTransaction, List<FinanceBalance> financeBalances,
                          ReferenceDataUtil referenceDataUtil, JobBroadcast jobBroadcast) {
    }

    private CalculatorEngine<Request, Transaction> engine = null;

    public TxCalculatorStg1( ) {
        Map<String, Calculator<?,?>> registry = new HashMap<>();

        registry.put(Transaction.Fields.transactionId.name(), TxnCalculators.transactionId());

        this.engine = new CalculatorEngine<>(Request.class, Transaction.class, registry);
    }

    public  Transaction calculate(Request request, Transaction transaction) {
        return engine.compute(request, transaction);
    }
}
