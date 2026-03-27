package com.example.inbound.functions;

import com.example.common.entity.input.FinanceBalance;
import com.example.common.entity.input.FinanceTransaction;
import com.example.common.output.Balance;
import com.example.common.output.Transaction;
import com.example.inbound.model.TxGroupReq;
import com.example.inbound.model.TxGroupRes;
import org.apache.commons.collections.CollectionUtils;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.util.Collector;

import java.util.Collection;
import java.util.LinkedList;
import java.util.Objects;
import java.util.stream.Stream;

import static java.util.Collections.emptyList;
import static java.util.Optional.ofNullable;
import static java.util.stream.Collectors.toList;

public class TxGroupReqOps {

    public static KeySelector<TxGroupReq, String> transactionGroupRequestKey() {
        return TxGroupReq::getKey;
    }

    public static MapFunction<FinanceTransaction, TxGroupReq> mapFinanceTransactionToRequest() {
        return  financeTransaction -> {
            TxGroupReq request = new TxGroupReq();
            request.setTransactionId(financeTransaction.getTransactionId());
            request.setUniqueId(financeTransaction.getUniqueId());
            request.setTransactions(new LinkedList<>());
            request.getTransactions().add(financeTransaction);
            return request;
        };
    }


    public static MapFunction<FinanceBalance, TxGroupReq> mapFinanceBalanceToRequest() {
        return  financeBalance -> {
            TxGroupReq request = new TxGroupReq();
            request.setTransactionId(financeBalance.getTransactionId());
            request.setUniqueId(financeBalance.getUniqueId());
            request.setBalances(new LinkedList<>());
            request.getBalances().add(financeBalance);
            return request;
        };
    }
    public static DataStream<TxGroupReq> getTransactionGroupRequestDataStream(DataStream<FinanceTransaction> transactionDs, DataStream<FinanceBalance> balanceDs) {
        SingleOutputStreamOperator<TxGroupReq> keyedGroupedTransactions = transactionDs.map(mapFinanceTransactionToRequest());
        SingleOutputStreamOperator<TxGroupReq> keyedGroupedBalances = balanceDs.map(mapFinanceBalanceToRequest());

        return keyedGroupedTransactions
                .union(keyedGroupedBalances).keyBy(transactionGroupRequestKey())
                .reduce(
                        (TxGroupReq t1, TxGroupReq t2) -> {
                            t1.setTransactions(
                                    Stream
                                            .of(ofNullable(t1.getTransactions()).orElse(emptyList()), ofNullable(t2.getTransactions()).orElse(emptyList()))
                                            .flatMap(Collection::stream)
                                            .filter(Objects::nonNull)
                                            .collect(toList())
                            );

                            t1.setBalances(
                                    Stream.of(ofNullable(t1.getBalances()).orElse(emptyList()), ofNullable(t2.getBalances()).orElse(emptyList()))
                                            .flatMap(Collection::stream)
                                            .filter(Objects::nonNull)
                                            .collect(toList())
                            );
                            return t1;
                        }
                );
    }
    public static FlatMapFunction<TxGroupRes, Transaction> mapTxGroupResToTransaction() {
        return new FlatMapFunction<TxGroupRes, Transaction>() {
            @Override
            public void flatMap(TxGroupRes value, Collector<Transaction> out) throws Exception {
                if (CollectionUtils.isNotEmpty(value.getTransactions())) {
                    value.getTransactions().forEach(out::collect);
                }
            }
        };
    }

    public static FlatMapFunction<TxGroupRes, Balance> mapTxGroupResToBalance() {
        return new FlatMapFunction<TxGroupRes, Balance>() {
            @Override
            public void flatMap(TxGroupRes value, Collector<Balance> out) throws Exception {
                if (CollectionUtils.isNotEmpty(value.getBalances())) {
                    value.getBalances().forEach(out::collect);
                }
            }
        };
    }
}
