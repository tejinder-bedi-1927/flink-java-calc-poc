package com.example.inbound.model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

import java.nio.file.Path;

@AllArgsConstructor
@Setter
@Getter
@ToString
public class InputDataFileGroup {

    String inputDataSrcCsiMappingPrefix;
    Path controlFilePath;
    Path transactionFilePath;
    Path balanceFilePath;
}
