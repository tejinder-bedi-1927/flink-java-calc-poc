package com.example.inbound.processor;

import com.example.common.entity.input.FinanceBalance;
import com.example.common.entity.input.FinanceTransaction;
import com.example.core.common.Literals;
import com.example.core.custom.FileSplitEnumerator;
import com.example.core.custom.TextLineBulkFormat;
import com.example.core.model.RecordWithSource;
import com.example.core.util.SpringEnvUtil;
import com.example.inbound.encoder.GenericEntityParser;
import com.example.inbound.functions.TxGroupEnricher;
import com.example.inbound.model.InputDataFileGroup;
import com.example.inbound.model.TxGroupReq;
import com.example.inbound.model.TxGroupRes;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.Map;
import java.util.stream.Collectors;

import static com.example.core.common.Constants.DELIMETER_PIPE;
import static com.example.core.common.Constants.LINE_BREAKER_NEW_LINE;
import static com.example.inbound.common.InboundConstants.INPUT_DATA_FILE_PATH_KEY;
import static com.example.inbound.functions.TxGroupReqOps.getTransactionGroupRequestDataStream;

@Slf4j
@Component("MainProcessor")
public class MainProcessor extends BaseProcessor {
    @Autowired
    StreamExecutionEnvironment flinkExecutionEnvironment;

    @Autowired
    SpringEnvUtil envUtil;

    @Override
    public Response apply(Request input) {
        try {
            Map<String, InputDataFileGroup> inputDataFileGroupMapping = getInputFilePathsForTransactionAndBalanceFile(input);

            DataStream<RecordWithSource<String>> transactionTextDatastream = getRecordWithSourceDataStream(getTextLineBulkFormat(), getTransactionFilePaths(inputDataFileGroupMapping), "txn-text-source");
            DataStream<FinanceTransaction> financeTransactionDataStream = transactionTextDatastream.map(new GenericEntityParser<>(FinanceTransaction.class, LINE_BREAKER_NEW_LINE, DELIMETER_PIPE, false)).returns(FinanceTransaction.class);

            DataStream<RecordWithSource<String>> balanceTextDatastream = getRecordWithSourceDataStream(getTextLineBulkFormat(), getBalanceFilePaths(inputDataFileGroupMapping), "bal-text-source");
            DataStream<FinanceBalance> financeBalanceDataStream = balanceTextDatastream.map(new GenericEntityParser<>(FinanceBalance.class, LINE_BREAKER_NEW_LINE, DELIMETER_PIPE, false)).returns(FinanceBalance.class);

            DataStream<TxGroupReq> txGroupReqDataStream = getTransactionGroupRequestDataStream(financeTransactionDataStream, financeBalanceDataStream);
            DataStream<TxGroupRes> txGroupResDataStream = txGroupReqDataStream.fullWindowPartition().mapPartition(new TxGroupEnricher());


//            transactionTextDatastream.print();
//            balanceTextDatastream.print();
            txGroupResDataStream.print();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        return null;
    }

    private Path[] getBalanceFilePaths(Map<String, InputDataFileGroup> inputDataFileGroupMapping) {
        return inputDataFileGroupMapping.values().stream()
                .map(InputDataFileGroup::getBalanceFilePath)
                .filter(java.nio.file.Path::isAbsolute)
                .map(inputPath -> {
                    String[] filePathParts = inputPath.toUri().getPath().split("/");
                    String fileName = filePathParts[filePathParts.length - 1];
                    return new Path(envUtil.getProperty(INPUT_DATA_FILE_PATH_KEY).concat("/").concat(fileName));
                })
                .toList().toArray(new org.apache.flink.core.fs.Path[0]);
    }

    private DataStream<RecordWithSource<String>> getRecordWithSourceDataStream(TextLineBulkFormat txtFormat, Path[] transactionFilePaths, String sourceName) {
        FileSource.FileSourceBuilder<RecordWithSource<String>> fileEnumerator = FileSource.forBulkFileFormat(txtFormat, transactionFilePaths)
                .setFileEnumerator(new FileSplitEnumerator.Builder().minSplitSizeInMb(1).maxSplitSizeInMb(1).build());
        return flinkExecutionEnvironment
                .fromSource(fileEnumerator.build(), WatermarkStrategy.noWatermarks(), sourceName);
    }

    private Path[] getTransactionFilePaths(Map<String, InputDataFileGroup> inputDataFileGroupMapping) {
        return inputDataFileGroupMapping.values().stream()
                .map(InputDataFileGroup::getTransactionFilePath)
                .filter(java.nio.file.Path::isAbsolute)
                .map(inputPath -> {
                    String[] filePathParts = inputPath.toUri().getPath().split("/");
                    String fileName = filePathParts[filePathParts.length - 1];
                    return new org.apache.flink.core.fs.Path(envUtil.getProperty(INPUT_DATA_FILE_PATH_KEY).concat("/").concat(fileName));
                })
                .toList().toArray(new Path[0]);

    }

    private static TextLineBulkFormat getTextLineBulkFormat() {
        return TextLineBulkFormat.builder()
                .charset(StandardCharsets.UTF_8)
                .lineSeparator(Literals.NEWLINE)
                .skipHeaderLines(1)
                .skipEmptyLines(true)
                .bufferSize(128 * 1024) // 128 KB

                .build();
    }

    private Map<String, InputDataFileGroup> getInputFilePathsForTransactionAndBalanceFile(Request input) {
        return input.filePaths().entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, entry -> readControlFileAndBuildInputDataFileGroup(entry.getKey(), entry.getValue())));


    }

    private InputDataFileGroup readControlFileAndBuildInputDataFileGroup(String fileName, java.nio.file.Path filePath) {
        String transactionFileName = filePath.getFileName().normalize().toString().replace(".trl", ".dat");
        String balanceFileName = filePath.getFileName().normalize().toString().replace("_txn_", "_bal_").replace(".trl", ".dat");
        java.nio.file.Path transactionFilePath = Paths.get(envUtil.getProperty(INPUT_DATA_FILE_PATH_KEY) + transactionFileName);
        java.nio.file.Path balanceFilePath = Paths.get(envUtil.getProperty(INPUT_DATA_FILE_PATH_KEY) + balanceFileName);
        return new InputDataFileGroup(fileName, filePath, transactionFilePath, balanceFilePath);
    }
}
