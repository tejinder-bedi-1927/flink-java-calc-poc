# AGENTS.md

## Architecture Overview
This is a multi-module Apache Flink-based proof-of-concept for financial calculations. It processes transaction and balance data from CSV files to compute updated balances using streaming jobs.

### Key Components
- **common**: Shared APIs, models, and entities. Defines `@Column` and `@FileNameColumn` annotations for CSV parsing with Univocity parsers. Input entities like `FinanceTransaction` and `FinanceBalance` have fields mapped to CSV columns by index.
- **core**: Spring Boot application that orchestrates Flink jobs. Jobs are Spring-managed beans implementing the `Job` interface. `JobUtil` runs jobs by name with base64-encoded JSON parameters.
- **inbound**: Data ingestion module using Univocity for CSV parsing and Jackson for serialization.
- **distribution**: Packaging module that creates an uber JAR with `com.example.core.Application` as the main class.

### Data Flow
1. CSV files are parsed into `FinanceTransaction` or `FinanceBalance` objects using reflection on `@Column`-annotated fields.
2. Flink streaming jobs process the data (e.g., aggregating transactions to update balances).
3. Results are output as `Transaction` and `Balance` entities (currently placeholders).

## Developer Workflows
- **Build**: Run `mvn clean package -pl distribution -am` to build the uber JAR in `distribution/target/flink-java-calc-poc.jar`.
- **Run**: Execute `java -cp flink-java-calc-poc.jar com.example.core.Application "jobName:base64EncodedJsonParams"` where params are a JSON map of job parameters.
- **Debug**: Use Flink's web UI or logs; jobs are Spring beans, so leverage Spring's debugging tools.
- **Test**: No tests visible; add unit tests for parsers and integration tests for Flink jobs.

## Project Conventions
- **Annotations**: Use `@Column(name="field_name", index=0)` for CSV fields; `@FileNameColumn` for the source file name.
- **Serialization**: All models implement `Serializable` or extend interfaces like `Model`/`Entity`.
- **Configuration**: Jackson `ObjectMapper` in `Constants` ignores unknown properties.
- **Job Parameters**: Passed as base64-encoded JSON strings, decoded to `Map<String, String>` and wrapped in `ParameterTool`.
- **Dependencies**: Managed in parent POM; uses Flink 1.20.3, Java 17, Lombok, Spring Boot 3.3.0, Univocity 2.9.1, Jackson 2.17.0.

## Patterns and Examples
- **CSV Parsing**: In `FinanceTransaction`, fields like `@Column(name="transaction_id", index=0)` map to CSV columns. Use Univocity `CsvParser` with bean binding.
- **Job Execution**: Implement `Job` interface (add `void execute(JobExecution jobExecution)` method). Register as Spring `@Component("jobName")`.
- **Parameter Handling**: Access params via `jobExecution.getParameterTool().get("key")`.
- **Error Handling**: Use `Status` enum for job states; log with SLF4J.

Reference files: `common/src/main/java/com/example/common/api/Column.java`, `core/src/main/java/com/example/core/util/JobUtil.java`, `core/src/main/java/com/example/core/model/JobExecution.java`.</content>
<parameter name="filePath">D:\Workspace\codebase\tejinder-bedi-1927\flink-java-calc-poc\AGENTS.md
