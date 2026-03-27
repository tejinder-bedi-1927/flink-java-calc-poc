package com.example.inbound.model;

import com.example.common.entity.input.FinanceBalance;
import com.example.common.entity.input.FinanceTransaction;
import com.example.core.common.Literals;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

import java.util.List;

@Getter
@Setter
@ToString
public class TxGroupReq {

    private String uniqueId;
    private String transactionId;
    private List<FinanceTransaction> transactions;
    private List<FinanceBalance> balances;

    public String getKey() {
        return uniqueId + Literals.COLON + transactionId;
    }

}
