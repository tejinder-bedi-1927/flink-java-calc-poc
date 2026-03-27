package com.example.inbound.encoder;

import com.example.common.api.Column;
import com.example.common.api.Entity;
import com.example.common.api.FileNameColumn;
import com.example.core.model.RecordWithSource;
import com.univocity.parsers.common.ParsingContext;
import com.univocity.parsers.common.processor.BeanListProcessor;
import com.univocity.parsers.csv.CsvParser;
import com.univocity.parsers.csv.CsvParserSettings;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static java.util.stream.Collectors.toMap;

public class GenericEntityParser<T extends Entity> extends RichMapFunction<RecordWithSource<String>, T> {
    private final Class<T> targetEntityClass;
    private final String lineBreaker;
    private final String delimiter;
    private final boolean hasHeader;
    private transient CsvParser parser;
    private transient BeanListProcessor<T> rowProcessor;

    public GenericEntityParser(Class<T> targetEntityClass, String lineBreaker, String delimiter, boolean hasHeader) {
        this.targetEntityClass = targetEntityClass;
        this.lineBreaker = lineBreaker;
        this.delimiter = delimiter;
        this.hasHeader = hasHeader;
    }

    @Override
    public void open(OpenContext openContext) throws Exception {
        super.open(openContext);
        rowProcessor = new BeanListProcessor<>(targetEntityClass);
        rowProcessor.getColumnMapper().attributesToIndexes(getMapOfFieldNameToIndexForEntity(targetEntityClass));

        CsvParserSettings settings = new CsvParserSettings();
        settings.getFormat().setLineSeparator(lineBreaker);
        settings.getFormat().setDelimiter(delimiter);
        settings.setHeaderExtractionEnabled(hasHeader);
        settings.setProcessor(rowProcessor);
        settings.setReadInputOnSeparateThread(false);
        parser = new CsvParser(settings);
    }

    @Override
    public T map(RecordWithSource<String> value) throws Exception {
        String recordString = value.getRecord();
//        if (recordString == null || recordString.trim().isEmpty()) {
//            System.err.println("Skipping empty record from source: " + value.getSourceName());
//            return null;
//        }

        // Create custom processor for this specific record (to set source name)
        CustomBeanListProcessor customProcessor = createCustomProcessor(value);
        customProcessor.getColumnMapper().attributesToIndexes(getMapOfFieldNameToIndexForEntity(targetEntityClass));

        // Configure CsvParser settings with the custom processor
        CsvParserSettings settings = new CsvParserSettings();
        settings.getFormat().setLineSeparator(lineBreaker);
        settings.getFormat().setDelimiter(delimiter);
        settings.setHeaderExtractionEnabled(hasHeader);
        settings.setProcessor(customProcessor);
        settings.setReadInputOnSeparateThread(false);

        // Create a temporary parser for this record
        CsvParser tempParser = new CsvParser(settings);

        // Clear previous beans from the processor before parsing a new line
        customProcessor.getBeans().clear();

        // Parse the line. UniVocity will use the customProcessor to populate beans.
        tempParser.parseLine(recordString);

        List<T> beans = customProcessor.getBeans();
        if (beans.isEmpty()) {
            System.err.println("Failed to parse line: '" + recordString + "' from source: " + value.getSourceName());
            return null; // Return null or throw a specific exception if parsing failed
        }
        if (beans.size() > 1) {
            System.err.println("Warning: Multiple beans parsed from a single line: '" + recordString + "'. Returning the first one.");
        }

        return beans.get(0); // Return the first (and ideally only) parsed bean
    }
    /**
     * Custom BeanListProcessor that extends the default behavior to also set
     * fields annotated with @FileNameColumn to the source name from RecordWithSource
     */
    private class CustomBeanListProcessor extends BeanListProcessor<T> {
        private final String sourceName;
        private Field fileNameField;

        public CustomBeanListProcessor(Class<T> beanClass, String sourceName) {
            super(beanClass);
            this.sourceName = sourceName;

            // Find the field annotated with @FileNameColumn
            Field[] fields = beanClass.getDeclaredFields();
            for (Field field : fields) {
                if (field.isAnnotationPresent(FileNameColumn.class)) {
                    this.fileNameField = field;
                    field.setAccessible(true); // Make private fields accessible
                    break; // Assuming only one field has @FileNameColumn annotation
                }
            }
        }

        @Override
        public void beanProcessed(T bean, ParsingContext context) {
            super.beanProcessed(bean, context);
            if (fileNameField != null && bean != null) {
                try {
                    fileNameField.set(bean, sourceName);
                } catch (IllegalAccessException e) {
                    System.err.println("Failed to set file name field: " + e.getMessage());
                }
            }
        }
    }

    /**
     * Creates a custom processor that handles both regular field mapping and FileNameColumn setting
     * @param value The RecordWithSource containing both the record data and source name
     * @return The custom processor instance
     */
    private CustomBeanListProcessor createCustomProcessor(RecordWithSource<String> value) { return new CustomBeanListProcessor(targetEntityClass, value.getSourceName()); }

    private Map<String, Integer> getMapOfFieldNameToIndexForEntity(Class<T> targetEntityClass) {
        return Arrays.stream(targetEntityClass.getDeclaredFields())
                .filter(field -> field.isAnnotationPresent(Column.class))
                .collect(toMap(Field::getName, field -> field.getAnnotation(Column.class).index()
                ));
    }
}
