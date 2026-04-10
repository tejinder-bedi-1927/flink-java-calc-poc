package com.example.common.refdata;

import com.example.common.api.Column;
import com.example.common.api.Entity;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

@Getter
@Setter
@ToString
public class PrivateBankingTransaction implements Entity {
    public record Key(String transactionId) {

    }

    @Column(name = "transaction_id", index = 0)
    private String transactionId;
    @Column(name = "unique_id", index = 1)
    private String uniqueId;
    @Column(name = "transaction_leg_number", index = 2)
    private String transactionLegNumber;

    public PrivateBankingTransaction.Key getKey() {
        return new PrivateBankingTransaction.Key(this.transactionId);
    }
}
