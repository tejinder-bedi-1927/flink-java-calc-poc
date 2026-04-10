package com.example;

import com.example.DataLoadConfig.*;
import com.example.common.api.Column;
import com.example.core.util.JsonUtil;
import com.fasterxml.jackson.core.type.TypeReference;
import com.univocity.parsers.common.processor.BeanListProcessor;
import com.univocity.parsers.csv.CsvParser;
import com.univocity.parsers.csv.CsvParserSettings;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

/**
 * Core reference-data loading service.
 *
 * <p>On application startup ({@link PostConstruct}) this service reads
 * {@code data_load_config.json}, iterates every active {@link RefDataEntry}, and
 * populates an in-memory registry keyed by {@code loadKey}. Each inner map is
 * keyed by the domain key produced by the configured {@code keyMethod}.
 *
 * <p>Public accessors are thread-safe; callers always receive an unmodifiable view.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DataLoadService {


    private static final String CONFIG_FILE = "data_load_config.json";
    private static final String DEFAULT_DELIMITER = "|";
    private static final String DEFAULT_LINE_SEPARATOR = "\n";
    private static final String ZIP_EXTENSION = ".z";

    @Autowired
    private Environment springEnv;
    @Autowired
    private ApplicationContext applicationContext;

    /**
     * loadKey → Map&lt;entityKey, entityValue&gt;
     */
    private final Map<String, Map<Object, Object>> dataRegistry = new ConcurrentHashMap<>();

// ================================================================
// Lifecycle
// ================================================================

    @PostConstruct
    public void init() {
        log.info("DataLoadService initialising ...");
        parseConfigFile().getRefDataEntries().forEach(this::processEntry);
        log.info("DataLoadService ready. Loaded datasets: {}", dataRegistry.keySet());
    }

    private void processEntry(RefDataEntry entry) {
        if (!entry.isActive()) {
            log.info("[{}] isActive=false - skipping.", entry.getLoadKey());
            return;
        }
        try {
            loadDataset(entry);
        } catch (Exception e) {
            log.error("[{}] Failed to load dataset - skipping. Cause: {}",
                    entry.getLoadKey(), e.getMessage(), e);
        }
    }

// ================================================================
// Public API
// ================================================================

    /**
     * Returns an unmodifiable view of the inner map for the given dataset.
     *
     * <pre>{@code
     * Map<PrivateBankingTransaction.Key, PrivateBankingTransaction> map =
     *         dataLoadService.getData("PBR_DATA");
     * }</pre>
     *
     * @param loadKey dataset identifier from JSON
     * @param <K>     key type (matches {@code keyClass})
     * @param <V>     value type (matches {@code valueClass})
     * @return unmodifiable map, or empty map if key is unknown
     */
    @SuppressWarnings("unchecked")
    public <K, V> Map<K, V> getData(String loadKey) {
        Map<Object, Object> inner = dataRegistry.get(loadKey);
        if (inner == null) {
            log.warn("getData() called for unknown loadKey: '{}'", loadKey);
            return Collections.emptyMap();
        }
        return Collections.unmodifiableMap((Map<K, V>) inner);
    }

    /**
     * Clears the cache and reloads all active datasets from disk.
     */
    public void refresh() {
        log.info("Refresh triggered - reloading all datasets ...");
        dataRegistry.clear();
        init();
    }

// ================================================================
// Config parsing  (via project-standard JsonUtil)
// ================================================================

    private DataLoadConfig parseConfigFile() {
        try (InputStream is = getClass().getClassLoader().getResourceAsStream(CONFIG_FILE)) {
            if (is == null) {
                throw new IllegalStateException("Config not found on classpath: " + CONFIG_FILE);
            }
            DataLoadConfig cfg = JsonUtil.fromJsonFile(CONFIG_FILE, new TypeReference<>() {});
            log.info("Parsed {} dataset entries from {}", cfg.getRefDataEntries().size(), CONFIG_FILE);
            return cfg;
        } catch (IOException e) {
            throw new IllegalStateException("Failed to parse config: " + CONFIG_FILE, e);
        }
    }

// ================================================================
// Dataset loading
// ================================================================

    @SuppressWarnings("unchecked")
    private void loadDataset(RefDataEntry entry) throws ClassNotFoundException, IOException {

        Class<?>  entityClass   = Class.forName(entry.getValueClass());
        String    directory     = resolveEnvProperty(entry.getFilePathPropertyKey(), entry.getLoadKey(),  "filePathPropertyKey");
        String    delimiter     = resolveDelimiter(entry);
        String    lineSeparator = resolveLineSeparator(entry);
        Method    keyMethod     = resolveKeyCreationMethod(entry.getKeyMethod(), entry.getLoadKey());

        log.info("[{}] Loading | class={} | dir={} | delim='{}' | lineSep='{}' | declaredFormat={} | fileFilter={} | recordFilter={}",
                entry.getLoadKey(), entry.getValueClass(), directory, delimiter,
                escapeForLog(lineSeparator), entry.getFileFormat(),
                filterMode(entry.getFileFilter()), filterMode(entry.getRecordFilter()));

        Map<Integer, Field> indexToField = buildIndexToFieldMap(entityClass);
        Predicate<String>   fileFilter   = resolveFileFilter(entry);
        Predicate<Object>   recordFilter = resolveRecordFilter(entry, indexToField);

        BeanListProcessor<Object> processor = new BeanListProcessor<>((Class<Object>) entityClass);
        processor.getColumnMapper().attributesToIndexes(buildFieldMapping(entityClass));

        CsvParserSettings settings = new CsvParserSettings();
        settings.getFormat().setLineSeparator(lineSeparator);
        settings.getFormat().setDelimiter(delimiter);
        settings.setHeaderExtractionEnabled(false);
        settings.setProcessor(processor);
        settings.setReadInputOnSeparateThread(false);

        CsvParser parser = new CsvParser(settings);

        Map<Object, Object> innerMap = new ConcurrentHashMap<>();

        Files.list(Paths.get(directory))
                .filter( p -> passesFileFilter(p, entry, fileFilter))
                .forEach( p -> loadFile(p, entry, processor, parser, recordFilter, keyMethod, innerMap));

        dataRegistry.put(entry.getLoadKey(), innerMap);
        log.info("[{}] Load complete - {} records.", entry.getLoadKey(), innerMap.size());
    }


    // ================================================================
// Environment resolution
// ================================================================

    private String resolveEnvProperty(String key, String loadKey, String label) {
        if (key == null || key.isBlank()) {
            log.debug("[{}] {} is blank - returning empty.", loadKey, label);
            return "";
        }
        String value = springEnv.getRequiredProperty(key);
        log.info("[{}] {} → '{}' = '{}'", loadKey, label, key, value);
        return value;
    }

    private String resolveDelimiter(RefDataEntry entry) {
        String d = entry.getFieldDelimiter();
        if (d == null || d.isBlank()) {
            log.warn("[{}] fieldDelimiter missing - defaulting to '{}'.", entry.getLoadKey(), DEFAULT_DELIMITER);
            return DEFAULT_DELIMITER;
        }
        return d;
    }

    /**
     * Resolves the line separator for this dataset entry.
     *
     * <p>Falls back to {@value DEFAULT_LINE_SEPARATOR} (Unix LF) when the JSON
     * field is absent or blank, and emits a {@code WARN} so operators are aware
     * of the fallback.
     *
     * @param entry the dataset config entry
     * @return the line separator string to use with Univocity
     */
    private String resolveLineSeparator(RefDataEntry entry) {
        String ls = entry.getLineSeparator();
        if (ls == null || ls.isEmpty()) {
            log.warn("[{}] lineSeparator missing - defaulting to '\\n'.", entry.getLoadKey());
            return DEFAULT_LINE_SEPARATOR;
        }
        log.info("[{}] lineSeparator resolved: '{}'", entry.getLoadKey(), escapeForLog(ls));
        return ls;
    }
// ================================================================
// File format detection & validation
// ================================================================

    /**
     * Detects the actual file format from the physical file extension:
     * <ul>
     *   <li>Ends with {@code .z}  → {@link FileFormat#ZIP}</li>
     *   <li>Anything else         → {@link FileFormat#DAT}</li>
     * </ul>
     *
     * <p>Cross-checks the detected format against the declared {@code fileFormat}
     * from JSON. Emits a {@code WARN} on mismatch but always returns the
     * <em>detected</em> format so the load proceeds correctly regardless of
     * any JSON misconfiguration.
     *
     * @param path      physical file path
     * @param declared  format declared in JSON config
     * @param loadKey   dataset key for log context
     * @return the format to use for reading (always based on actual extension)
     */
    private FileFormat detectAndValidateFormat(Path path, FileFormat declared, String loadKey) {
        FileFormat detected = path.getFileName().toString().toLowerCase().endsWith(ZIP_EXTENSION)
                ? FileFormat.ZIP
                : FileFormat.DAT;

        if (detected != declared) {
            log.warn("[{}] File format mismatch for '{}': JSON declares '{}' but extension indicates '{}'. "
                            + "JSON config is incorrect - reading as '{}'.",
                    loadKey, path.getFileName(), declared, detected, detected);
        } else {
            log.debug("[{}] File format '{}' confirmed for '{}'.", loadKey, detected, path.getFileName());
        }
        return detected;
    }

// ================================================================
// Key creation
// ================================================================

    /**
     * Splits {@code "fully.qualified.ClassName.methodName"} on the last {@code '.'},
     * loads the class, and returns the no-arg method.
     */
    private Method resolveKeyCreationMethod(String fqMethod, String loadKey) {
        if (fqMethod == null || fqMethod.isBlank()) {
            throw new IllegalStateException("[" + loadKey + "] keyMethod is missing.");
        }
        int dot = fqMethod.lastIndexOf( '.');
        if (dot < 0) {
            throw new IllegalStateException(
                    "[" + loadKey + "] keyMethod must be 'ClassName.methodName', got: " + fqMethod);
        }
        String className  = fqMethod.substring(0, dot);
        String methodName = fqMethod.substring( dot + 1);
        try {
            Method m = Class.forName(className).getDeclaredMethod(methodName);
            m.setAccessible(true);
            log.info("[{}] Key method resolved: {}.{}()", loadKey, className, methodName);
            return m;
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("[" + loadKey + "] Class not found: " + className, e);
        } catch (NoSuchMethodException e) {
            throw new IllegalStateException(
                    "[" + loadKey + "] Method '" + methodName + "' not found on: " + className, e);
        }
    }
    private Object createEntityKey(Object entity, Method keyMethod, String loadKey) {
        try {
            return Objects.requireNonNull(keyMethod.invoke(entity),
                    "[" + loadKey + "] Key method returned null for entity: " + entity);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "[" + loadKey + "] Key creation failed for entity: " + entity, e);
        }
    }

// ================================================================
// Filter resolution
// ================================================================

    @SuppressWarnings("unchecked")
    private Predicate<String> resolveFileFilter(RefDataEntry entry) {
        FilterConfig cfg = entry.getFileFilter();
        if (cfg == null || cfg.getMode() == null || cfg.getMode() == FilterMode.NONE) {
            return s -> true;
        }
        switch (cfg.getMode()) {
            case BEAN:
                return (Predicate<String>) resolveBean(cfg.getId(), entry.getLoadKey(), "fileFilter");
            case INLINE:
                return buildInlineFilePredicate(cfg.getConditions(), entry.getLoadKey());
            default:
                return s -> true;
        }
    }

    @SuppressWarnings("unchecked")
    private Predicate<Object> resolveRecordFilter(RefDataEntry entry, Map<Integer, Field> indexToField) {
        FilterConfig cfg = entry.getRecordFilter();
        if (cfg == null || cfg.getMode() == null || cfg.getMode() == FilterMode.NONE) {
            return e -> true;
        }
        switch (cfg.getMode()) {
            case BEAN:
                return (Predicate<Object>) resolveBean(cfg.getId(), entry.getLoadKey(), "recordFilter");
            case INLINE:
                return buildInlineRecordPredicate(cfg.getConditions(), indexToField, entry.getLoadKey());
            default:
                return e -> true;
        }
    }

    private Object resolveBean(String id, String loadKey, String filterLabel) {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException(
                    "[" + loadKey + "] " + filterLabel + " mode=BEAN but 'id' is missing.");
        }
        log.info("[{}] {} bean resolved: '{}'", loadKey, filterLabel, id);
        return applicationContext.getBean(id);
    }


// ================================================================
// INLINE predicate builders
// ================================================================

    private Predicate<String> buildInlineFilePredicate(List<FilterCondition> conditions, String loadKey) {
        if (conditions == null || conditions.isEmpty()) return s -> true;
        return conditions.stream()
                .map(c -> fileConditionPredicate(c.getFilterType(), c.getValue()))
                .reduce(s -> true, Predicate::and);
    }

    private Predicate<String> fileConditionPredicate(String filterType, String value) {
        switch (filterType.toUpperCase()) {
            case "CONTAINS":
                return s -> s.contains(value);
            case "ENDS_WITH":
                return s -> s.endsWith(value);
            case "STARTS_WITH":
                return s -> s.startsWith(value);
            default:
                log.warn("Unknown file filterType '{}' - always-true applied.", filterType);
                return s -> true;
        }
    }

    private Predicate<Object> buildInlineRecordPredicate(List<FilterCondition> conditions,
                                                         Map<Integer, Field> indexToField,
                                                         String loadKey) {
        if (conditions == null || conditions.isEmpty()) return e -> true;
        return conditions.stream()
                .map(c -> {
                    Field f = indexToField.get(c.getColumnIndex());
                    if (f == null) {
                        log.warn("[{}] No @Column(index={}) found - condition skipped.",
                                loadKey, c.getColumnIndex());
                        return (Predicate<Object>) e -> true;
                    }
                    f.setAccessible(true);
                    return recordConditionPredicate(f, c.getFilterType(), c.getValue(), loadKey);
                })
                .reduce(e -> true, Predicate::and);
    }

    private Predicate<Object> recordConditionPredicate(Field field, String filterType,
                                                       String value, String loadKey) {
        switch (filterType.toUpperCase()) {
            case "EQUALS":
                return e -> fieldStr(e, field, loadKey).equals(value);
            case "NOT_EQUALS":
                return e -> !fieldStr(e, field, loadKey).equals(value);
            case "CONTAINS":
                return e -> fieldStr(e, field, loadKey).contains(value);
            case "STARTS_WITH":
                return e -> fieldStr(e, field, loadKey).startsWith(value);
            case "NOT_EMPTY":
                return e -> !fieldStr(e, field, loadKey).isBlank();
            default:
                log.warn("[{}] Unknown record filterType '{}' - always-true applied.", loadKey, filterType);
                return e -> true;
        }
    }

    private String fieldStr(Object entity, Field field, String loadKey) {
        try {
            Object v = field.get(entity);
            return v != null ? v.toString().trim() : "";
        } catch (IllegalAccessException e) {
            log.warn("[{}] Cannot read field '{}' - treating as empty.", loadKey, field.getName());
            return "";
        }
    }

// ================================================================
// File-name filtering
// ================================================================

    /**
     * Evaluates whether a file should be loaded by delegating entirely to the
     * configured {@code fileFilter} predicate.
     *
     * <p>All file-selection logic (including any period-based checks) must be
     * expressed inside the filter bean or inline conditions declared in JSON.
     * There is no framework-level period filter.
     *
     * @param path       candidate file path
     * @param entry      dataset config entry (used for logging only)
     * @param fileFilter resolved predicate from config
     * @return {@code true} if the file should be loaded
     */
    private boolean passesFileFilter(Path path, RefDataEntry entry, Predicate<String> fileFilter) {
        String name = path.getFileName().toString();
        boolean ok = fileFilter.test(name);
        if (!ok) {
            log.debug("[{}] Excluded by file filter: {}", entry.getLoadKey(), name);
        }
        return ok;
    }

// ================================================================
// File loading  (DAT and ZIP)
// ================================================================

    /**
     * Detects the effective file format, opens the appropriate stream, and
     * processes each line through the pipeline:
     * <pre>
     *   parseLine() → POJO → recordFilter → createKey → innerMap.put
     * </pre>
     *
     * <p>For {@link FileFormat#ZIP} files the {@link ZipInputStream} is opened
     * and the first {@link ZipEntry} is read line-by-line. All other entries
     * in the archive are ignored.
     */
    private void loadFile(Path path, RefDataEntry entry,
                          BeanListProcessor<Object> processor, CsvParser parser,
                          Predicate<Object> recordFilter, Method keyMethod,
                          Map<Object, Object> innerMap) {

        FileFormat effectiveFormat = detectAndValidateFormat(path, entry.getFileFormat(), entry.getLoadKey());

        log.debug("[{}] Processing file '{}' as {}.", entry.getLoadKey(), path.getFileName(), effectiveFormat);
        long[] counters = {0L, 0L}; // [lines, accepted]

        try {
            if (effectiveFormat == FileFormat.ZIP) {
                loadZipFile(path, entry, processor, parser, recordFilter, keyMethod, innerMap, counters);
            } else {
                loadDatFile(path, entry, processor, parser, recordFilter, keyMethod, innerMap, counters);
            }
            log.info("[{}] '{}': {} lines, {} accepted.",
                    entry.getLoadKey(), path.getFileName(), counters[0], counters[1]);

        } catch (IOException e) {
            throw new IllegalStateException(
                    "[" + entry.getLoadKey() + "] Failed to read file: " + path, e);
        }
    }

    /**
     * Reads a plain DAT file line-by-line using {@link Files#lines}.
     */
    private void loadDatFile(Path path, RefDataEntry entry,
                             BeanListProcessor<Object> processor, CsvParser parser,
                             Predicate<Object> recordFilter, Method keyMethod,
                             Map<Object, Object> innerMap, long[] counters) throws IOException {
        try (Stream<String> lines = Files.lines(path, StandardCharsets.UTF_8)) {
            lines.forEach(line ->
                    processLine(line, entry.getLoadKey(), processor, parser, recordFilter, keyMethod, innerMap, counters));
        }
    }

    /**
     * Opens a {@code .z} file as a {@link ZipInputStream}, advances to the first
     * {@link ZipEntry}, and reads it line-by-line.
     *
     * <p>Only the first entry in the archive is processed; any additional entries
     * are ignored (standard convention for single-file archives).
     */
    private void loadZipFile(Path path, RefDataEntry entry,
                             BeanListProcessor<Object> processor, CsvParser parser,
                             Predicate<Object> recordFilter, Method keyMethod,
                             Map<Object, Object> innerMap, long[] counters) throws IOException {

        try (ZipInputStream zis = new ZipInputStream(Files.newInputStream(path), StandardCharsets.UTF_8)) {

            ZipEntry zipEntry = zis.getNextEntry();
            if (zipEntry == null) {
                log.warn("[{}] ZIP archive '{}' contains no entries - skipping.",
                        entry.getLoadKey(), path.getFileName());
                return;
            }

            log.debug("[{}] Reading ZIP entry '{}' from archive '{}'.",
                    entry.getLoadKey(), zipEntry.getName(), path.getFileName());

            // Wrap the ZipInputStream in a BufferedReader — do NOT close the reader
            // here as that would close the underlying ZipInputStream prematurely.
            BufferedReader reader = new BufferedReader(new InputStreamReader(zis, StandardCharsets.UTF_8));
            reader.lines().forEach(line ->
                    processLine(line, entry.getLoadKey(), processor, parser, recordFilter, keyMethod, innerMap, counters));

            zis.closeEntry();
        }
    }

    /**
     * Processes a single raw line through the full pipeline:
     * <pre>
     *   parseLine() → POJO → recordFilter → createKey → innerMap.put
     * </pre>
     */
    private void processLine(String line, String loadKey,
                             BeanListProcessor<Object> processor, CsvParser parser,
                             Predicate<Object> recordFilter, Method keyMethod,
                             Map<Object, Object> innerMap, long[] counters) {
        counters[0]++;
        processor.getBeans().clear();
        parser.parseLine(line);

        if (processor.getBeans().isEmpty()) return;

        Object entity = processor.getBeans().get(0);

        if (!recordFilter.test(entity)) {
            log.trace("[{}] Line {} excluded by record filter.", loadKey, counters[0]);
            return;
        }

        Object key = createEntityKey(entity, keyMethod, loadKey);
        innerMap.put(key, entity);
        counters[1]++;
    }

// ================================================================
// Reflection utilities
// ================================================================

    private static Map<String, Integer> buildFieldMapping(Class<?> clazz) {
        return Arrays.stream(clazz.getDeclaredFields())
                .filter(f -> f.isAnnotationPresent(Column.class))
                .collect(Collectors.toMap(Field::getName, f -> f.getAnnotation(Column.class).index()));
    }

    private static Map<Integer, Field> buildIndexToFieldMap(Class<?> clazz) {
        return Arrays.stream(clazz.getDeclaredFields())
                .filter(f -> f.isAnnotationPresent(Column.class))
                .collect(Collectors.toMap(f -> f.getAnnotation(Column.class).index(), f -> f));
    }

// ================================================================
// Helpers
// ================================================================

    private static String filterMode(FilterConfig cfg) {
        return cfg != null && cfg.getMode() != null ? cfg.getMode().name() : FilterMode.NONE.name();
    }

    /**
     * Escapes control characters in a separator string for safe log output.
     * e.g. {@code "\n"} → {@code "\\n"}, {@code "\r\n"} → {@code "\\r\\n"}.
     */
    private static String escapeForLog(String s) {
        return s.replace("\r", "\\r").replace("\n", "\\n");
    }
}
