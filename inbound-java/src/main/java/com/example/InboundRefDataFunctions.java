package com.example;

import com.example.common.refdata.PrivateBankingTransaction;
import com.example.common.refdata.RiskFile;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

import java.util.function.Predicate;

/**
 * Factory component that declares Spring {@link Bean}s for file-name and record-level
 * predicates used by {@link com.example.DataLoadService}.
 *
 * <p>Each dataset pair — {@code *FileFilter} and {@code *RecordFilter} — is registered
 * as a named bean that is resolved at startup via the {@code BEAN} filter mode.
 *
 * <p>File filters are constructed once at bean-creation time: the expected reporting
 * period substring is resolved from the Spring {@link Environment} eagerly so that
 * configuration problems surface immediately on startup rather than at first use.
 *
 * <p>Record filters perform lightweight null/blank checks on the primary identifier
 * field of each entity to guard against malformed or incomplete file rows.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class InboundRefDataFunctions {

    // -----------------------------------------------------------------------
    // Dependencies
    // -----------------------------------------------------------------------

    private final Environment springEnv;

    // -----------------------------------------------------------------------
    // Property keys
    // -----------------------------------------------------------------------


    // -----------------------------------------------------------------------
    // PBR_DATA — file filter
    // -----------------------------------------------------------------------

    @Bean("pbrFileFilter")
    public Predicate<String> pbrFileFilter() {
        log.info("PBR_DATA file filter initialised ");

        return fileName -> {
            if (fileName == null) {
                log.debug("PBR_DATA file filter: rejecting null file name.");
                return false;
            }
            boolean accepted = fileName.contains("private_banking_transaction.dat")
//                    && fileName.contains(PBR_FILE_INFIX)
//                    && fileName.endsWith(PBR_FILE_SUFFIX)
                    ;
            log.debug("PBR_DATA file filter: '{}' → {}.", fileName, accepted ? "ACCEPT" : "REJECT");
            return accepted;
        };
    }

    // -----------------------------------------------------------------------
    // PBR_DATA — record filter
    // -----------------------------------------------------------------------

    /**
     * Record predicate for {@code PBR_DATA}.
     *
     * <p>Rejects any {@link PrivateBankingTransaction} where the primary identifier
     * ({@code transactionId}) is {@code null} or blank, as such records cannot be
     * keyed and would silently overwrite each other under a {@code null} map key.
     *
     * @return a {@code Predicate<PrivateBankingTransaction>}
     */
    @Bean("pbrRecordFilter")
    public Predicate<PrivateBankingTransaction> pbrRecordFilter() {
        log.info("PBR_DATA record filter initialised — rejecting records with null/blank transactionId.");
        return transaction -> {
            if (transaction == null) {
                log.debug("PBR_DATA record filter: rejecting null entity.");
                return false;
            }
            String id = transaction.getTransactionId();
            boolean accepted = id != null && !id.isBlank();
            if (!accepted) {
                log.debug("PBR_DATA record filter: rejecting record — transactionId is null or blank.");
            }
            return accepted;
        };
    }

    // -----------------------------------------------------------------------
    // RISK_DATA — file filter
    // -----------------------------------------------------------------------

    @Bean("riskFileFilter")
    public Predicate<String> riskFileFilter() {
        log.info("RISK_DATA file filter initialised ");

        return fileName -> {
            if (fileName == null) {
                log.debug("RISK_DATA file filter: rejecting null file name.");
                return false;
            }
            boolean accepted = fileName.contains("risk_data")
//                    && fileName.contains(RISK_FILE_INFIX)
//                    && fileName.endsWith(RISK_FILE_SUFFIX)
                    ;
            log.debug("RISK_DATA file filter: '{}' → {}.", fileName, accepted ? "ACCEPT" : "REJECT");
            return accepted;
        };
    }

    // -----------------------------------------------------------------------
    // RISK_DATA — record filter
    // -----------------------------------------------------------------------

    /**
     * Record predicate for {@code RISK_DATA}.
     *
     * <p>Rejects any {@link RiskFile} where the primary identifier ({@code riskId})
     * is {@code null} or blank.
     *
     * @return a {@code Predicate<RiskFile>}
     */
    @Bean("riskRecordFilter")
    public Predicate<RiskFile> riskRecordFilter() {
        log.info("RISK_DATA record filter initialised — rejecting records with null/blank riskId.");
        return riskFile -> {
            if (riskFile == null) {
                log.debug("RISK_DATA record filter: rejecting null entity.");
                return false;
            }
            String id = riskFile.getTransactionId();
            boolean accepted = id != null && !id.isBlank();
            if (!accepted) {
                log.debug("RISK_DATA record filter: rejecting record — riskId is null or blank.");
            }
            return accepted;
        };
    }
}
