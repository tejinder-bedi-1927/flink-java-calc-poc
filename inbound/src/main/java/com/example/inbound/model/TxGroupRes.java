package com.example.inbound.model;

import com.example.common.entity.input.FinanceBalance;
import com.example.common.entity.input.FinanceTransaction;
import com.example.common.output.Balance;
import com.example.common.output.Transaction;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;

import java.util.List;

@Getter
@Setter
@NoArgsConstructor
@ToString
public class TxGroupRes {

    private String uniqueId;
    private String transactionId;
    private List<Transaction> transactions;
    private List<Balance> balances;

}
