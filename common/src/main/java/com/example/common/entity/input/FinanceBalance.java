package com.example.common.entity.input;

import com.example.common.api.Column;
import com.example.common.api.Entity;
import com.example.common.api.FileNameColumn;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

@Getter
@Setter
@ToString
public class FinanceBalance implements Entity {
    @FileNameColumn
    private String fileName;

    @Column(name = "transaction_id", index = 0)
    private String transactionId;
    @Column(name = "unique_id", index = 1)
    private String uniqueId;
    @Column(name = "transaction_leg_number", index = 2)
    private String transactionLegNumber;
    @Column(name = "bal_type", index = 3)
    private String balType;
    @Column(name = "field_2", index = 4)
    private String field2;
    @Column(name = "field_3", index = 5)
    private String field3;
    @Column(name = "field_4", index = 6)
    private String field4;
    @Column(name = "field_5", index = 7)
    private String field5;
    @Column(name = "field_6", index = 8)
    private String field6;
    @Column(name = "field_7", index = 9)
    private String field7;
    @Column(name = "field_8", index = 10)
    private String field8;
    @Column(name = "field_9", index = 11)
    private String field9;
    @Column(name = "field_10", index = 12)
    private String field10;
    @Column(name = "field_11", index = 13)
    private String field11;
    @Column(name = "field_12", index = 14)
    private String field12;
    @Column(name = "field_13", index = 15)
    private String field13;
    @Column(name = "field_14", index = 16)
    private String field14;
    @Column(name = "field_15", index = 17)
    private String field15;
    @Column(name = "field_16", index = 18)
    private String field16;
    @Column(name = "field_17", index = 19)
    private String field17;
    @Column(name = "field_18", index = 20)
    private String field18;
    @Column(name = "field_19", index = 21)
    private String field19;
    @Column(name = "field_20", index = 22)
    private String field20;
    @Column(name = "field_21", index = 23)
    private String field21;
    @Column(name = "field_22", index = 24)
    private String field22;
    @Column(name = "field_23", index = 25)
    private String field23;
    @Column(name = "field_24", index = 26)
    private String field24;
    @Column(name = "field_25", index = 27)
    private String field25;
    @Column(name = "field_26", index = 28)
    private String field26;
    @Column(name = "field_27", index = 29)
    private String field27;
    @Column(name = "field_28", index = 30)
    private String field28;
    @Column(name = "field_29", index = 31)
    private String field29;
    @Column(name = "field_30", index = 32)
    private String field30;
    @Column(name = "field_31", index = 33)
    private String field31;
    @Column(name = "field_32", index = 34)
    private String field32;
    @Column(name = "field_33", index = 35)
    private String field33;
    @Column(name = "field_34", index = 36)
    private String field34;
    @Column(name = "field_35", index = 37)
    private String field35;
    @Column(name = "field_36", index = 38)
    private String field36;
    @Column(name = "field_37", index = 39)
    private String field37;
    @Column(name = "field_38", index = 40)
    private String field38;
    @Column(name = "field_39", index = 41)
    private String field39;
    @Column(name = "field_40", index = 42)
    private String field40;
    @Column(name = "field_41", index = 43)
    private String field41;
    @Column(name = "field_42", index = 44)
    private String field42;
    @Column(name = "field_43", index = 45)
    private String field43;
    @Column(name = "field_44", index = 46)
    private String field44;
    @Column(name = "field_45", index = 47)
    private String field45;
    @Column(name = "field_46", index = 48)
    private String field46;
    @Column(name = "field_47", index = 49)
    private String field47;
    @Column(name = "field_48", index = 50)
    private String field48;
    @Column(name = "field_49", index = 51)
    private String field49;
    @Column(name = "field_50", index = 52)
    private String field50;
}
