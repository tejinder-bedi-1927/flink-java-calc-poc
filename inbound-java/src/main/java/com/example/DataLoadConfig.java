package com.example;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * Root POJO mapped from {@code data_load_config.json}.
 * Drives all reference-data loading behaviour at startup.
 */
@Data
@NoArgsConstructor
public class DataLoadConfig {

    @JsonProperty("ref_data_entries")
    private List<RefDataEntry> refDataEntries;

    // -------------------------------------------------------------------------
    // Enums
    // -------------------------------------------------------------------------

    public enum FileFormat {
        DAT, ZIP
    }

    public enum FilterMode {
        /**
         * Delegate to a Spring bean that implements {@code Predicate}.
         */
        BEAN,
        /**
         * Build predicate inline from {@link FilterCondition} list.
         */
        INLINE,
        /**
         * No filtering — accept everything.
         */
        NONE
    }

    // -------------------------------------------------------------------------
    // Inner classes
    // -------------------------------------------------------------------------

    @Data
    @NoArgsConstructor
    public static class RefDataEntry {

        /**
         * Unique key used to retrieve this dataset via {@code DataLoadService.getData()}.
         */
        @JsonProperty("load_key")
        private String loadKey;

        /**
         * When {@code false} this entry is skipped entirely during init. Default: {@code true}.
         */
        @JsonProperty("is_active")
        private boolean isActive = true;

        /**
         * Fully-qualified class name of the domain key object (e.g. a composite key POJO).
         * If the key is produced directly by {@code keyMethod}, this field is informational only.
         */
        @JsonProperty("key_class")
        private String keyClass;

        /**
         * Fully-qualified class name of the entity/value POJO to parse each record into.
         */
        @JsonProperty("value_class")
        private String valueClass;

        /**
         * FQN of the static method that derives the map key from a parsed entity.
         * Format: {@code "ClassName.methodName"} (e.g. {@code "KeyFactory.buildPbrKey"}).
         */
        @JsonProperty("key_method")
        private String keyMethod;

        /**
         * Spring {@link org.springframework.core.env.Environment} property key whose value
         * is the directory path containing the data files for this dataset.
         */
        @JsonProperty("file_path_property_key")
        private String filePathPropertyKey;

        /**
         * Field delimiter used by the flat file. Default: {@code |}.
         */
        @JsonProperty("field_delimiter")
        private String fieldDelimiter = "|";

        /**
         * Line separator used by the flat file. Default: {@code \n}.
         */
        @JsonProperty("line_separator")
        private String lineSeparator = "\n";

        /**
         * Declares the expected file format. Detection always uses the file extension. Default: {@code DAT}.
         */
        @JsonProperty("file_format")
        private FileFormat fileFormat = FileFormat.DAT;

        /**
         * Optional predicate configuration for file-name filtering.
         */
        @JsonProperty("file_filter")
        private FilterConfig fileFilter;

        /**
         * Optional predicate configuration for record-level filtering.
         */
        @JsonProperty("record_filter")
        private FilterConfig recordFilter;
    }

    @Data
    @NoArgsConstructor
    public static class FilterConfig {

        /**
         * How the predicate should be resolved.
         */
        @JsonProperty("mode")
        private FilterMode mode = FilterMode.NONE;

        /**
         * Spring bean name — required when {@code mode} is {@link FilterMode#BEAN}.
         * The bean must implement {@code java.util.function.Predicate}.
         */
        @JsonProperty("id")
        private String id;

        /**
         * Ordered list of conditions AND-combined — used when {@code mode} is
         * {@link FilterMode#INLINE}.
         */
        @JsonProperty("conditions")
        private List<FilterCondition> conditions;
    }

    @Data
    @NoArgsConstructor
    public static class FilterCondition {

        /**
         * Zero-based column index in the parsed record (for record filters) or
         * character position hint (for file-name filters using string operators).
         */
        @JsonProperty("column_index")
        private int columnIndex;

        /**
         * Operator token. File-name operators: {@code CONTAINS}, {@code ENDS_WITH},
         * {@code STARTS_WITH}. Record operators: {@code EQUALS}, {@code NOT_EQUALS},
         * {@code CONTAINS}, {@code STARTS_WITH}, {@code NOT_EMPTY}.
         */
        @JsonProperty("filter_type")
        private String filterType;

        /**
         * The comparison value.
         */
        @JsonProperty("value")
        private String value;
    }
}
