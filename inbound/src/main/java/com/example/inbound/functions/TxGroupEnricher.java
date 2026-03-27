package com.example.inbound.functions;

import com.example.common.entity.input.*;
import com.example.common.output.*;
import com.example.common.refdata.*;
import com.example.inbound.calculator.BalCalculatorStg1;
import com.example.inbound.calculator.TxCalculatorStg1;
import com.example.inbound.model.*;
import lombok.extern.slf4j.*;
import org.apache.commons.collections.*;
import org.apache.flink.api.common.functions.*;
import org.apache.flink.configuration.*;
import org.apache.flink.util.*;

import java.util.*;

import static com.google.common.collect.Maps.*;
import static java.util.stream.Collectors.*;

@Slf4j
public class TxGroupEnricher extends RichMapPartitionFunction<TxGroupReq, TxGroupRes> {

    transient private JobBroadcast jobBroadcast;
    transient private ReferenceDataUtil referenceDataUtil;
    transient private TxCalculatorStg1 txCalculatorStg1;
    transient private BalCalculatorStg1 balCalculatorStg1;
//    transient private RefCalculaterStg refCalculaterStg;

    @Override
    public void mapPartition(Iterable<TxGroupReq> iterable, Collector<TxGroupRes> collector) throws Exception {

        Set<Transaction> transactionsToEnrich = new HashSet<>();
        //Run Stage 1 Calculations for each TransactionGroupRequest
        for (TxGroupReq request : iterable) {
            TxGroupRes response = runStage1Calculation(request);

            transactionsToEnrich.addAll(response.getTransactions());

            collector.collect(response);
            //Populate Security/Customer/Collateral/Agreement Request Details
        }

        //Make Rest API Calls to fetch Security/Customer/Collateral/Agreement Details
        //Store the fetched Response Details in ReferenceDataUtil
//        refCalculaterStg.calculate(new RefCalculaterStg.Request(transactionsToEnrich, referenceDataUtil, jobBroadcast));

        //Run Stage 2 Calculations for each Intermediate Response
    }

    @Override
    public void open(Configuration parameters) throws Exception {
//        this.jobBroadcast = (JobBroadcast) getRuntimeContext().getExecutionConfig().getGlobalJobParameters();
        this.referenceDataUtil = null; // Initialize ReferenceDataUtil using LO and Supplemental Data
        this.txCalculatorStg1 = new TxCalculatorStg1();
        this.balCalculatorStg1 = new BalCalculatorStg1();
//        this.refCalculaterStg = new RefCalculaterStg();
    }

    private TxGroupRes runStage1Calculation(TxGroupReq request) throws Exception {
        TxGroupRes response = new TxGroupRes();
        response.setBalances(new LinkedList<>());
        response.setTransactions(new LinkedList<>());
        response.setTransactionId(request.getTransactionId());
        response.setUniqueId(request.getUniqueId());

        Map<String, Transaction> legNumberToTransactionMapping = newHashMap();
        Map<String, List<FinanceBalance>> legNumberToFinanceBalancesMapping = CollectionUtils.isEmpty(request.getBalances()) ? newHashMap() : request.getBalances().stream().collect(groupingBy(FinanceBalance::getTransactionLegNumber));

        for (FinanceTransaction financeTransaction : request.getTransactions()) {
            String legNumberKey = financeTransaction.getTransactionLegNumber();
            List<FinanceBalance> financeBalances = legNumberToFinanceBalancesMapping.getOrDefault(legNumberKey, List.of());
            TxCalculatorStg1.Request txnRequest = new TxCalculatorStg1.Request(financeTransaction, financeBalances, referenceDataUtil, jobBroadcast);
            Transaction outputTxn = txCalculatorStg1.calculate(txnRequest, new Transaction());
            legNumberToTransactionMapping.put(legNumberKey, outputTxn);
            response.getTransactions().add(outputTxn);
        }

//        for (FinanceBalance financeBalance : request.getBalances()) {
//            String transactionLegNbr = financeBalance.getTransactionLegNumber();
//            Transaction transaction = legNumberToTransactionMapping.get(transactionLegNbr);
//            BalCalculatorStg1.Request balRequest = new BalCalculatorStg1.Request(financeBalance, transaction, referenceDataUtil, jobBroadcast);
//            Balance outputBal = balCalculatorStg1.calculate(balRequest, new Balance());
//            response.getBalances().add(outputBal);
//        }

        return response;
    }
}
