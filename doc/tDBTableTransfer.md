# tDBTableTransfer

Talend component to copy a table or the result of a query from one database into a table of another (or the same) database, or into a CSV file, as fast as possible.

> **Applies to:** component version 17.2 (`pom.xml`), code state December 2026.
> **Variants:** this document describes the generic component `tDBTableTransfer`. The database-specific variants share almost all settings and are described as differences only:
>
> | Component | Target database | Palette | Documentation |
> |---|---|---|---|
> | `tDBTableTransfer` | any JDBC database | Databases/DB2 | this document |
> | `tMysqlTableTransfer` | MySQL / MariaDB | Databases/MySQL | [tMysqlTableTransfer.md](tMysqlTableTransfer.md) |
> | `tPostgresqlTableTransfer` | PostgreSQL | Databases/PostgreSQL | [tPostgresqlTableTransfer.md](tPostgresqlTableTransfer.md) |
>
> The source can be any JDBC database in all variants. Only the target decides which variant to use. Prefer a specific variant if it exists for your target database: it offers conflict handling and uses the correct `TRUNCATE` syntax (see [Known limitations](#known-limitations)).

## Contents

1. [How it works](#how-it-works)
2. [Installation](#installation)
3. [Prerequisites](#prerequisites)
4. [Quick start](#quick-start)
5. [Basic settings](#basic-settings)
6. [Advanced settings](#advanced-settings)
7. [Column mapping rules](#column-mapping-rules)
8. [Commit and transaction behaviour](#commit-and-transaction-behaviour)
9. [Error handling](#error-handling)
10. [Backup file format](#backup-file-format)
11. [Return values](#return-values)
12. [Logging](#logging)
13. [Performance](#performance)
14. [Scenarios](#scenarios)
15. [Known limitations](#known-limitations)
16. [Troubleshooting](#troubleshooting)

## How it works

- The component reads from a **source connection** and writes into a **target table** using a **target connection**. Both connections come from connection components placed before it in the job (for example `tDBConnection`, `tPostgresqlConnection`).
- The source is either a table (the component generates `select * from <table> [where ...]`) or a self-defined query.
- Source and target columns are matched **by name** (case-insensitive). No schema has to be defined in Talend; the component has no input or output flow.
- A reader thread and a writer thread run in parallel and are connected by a queue. Reading and writing therefore happen at the same time.
- The writer uses JDBC batch inserts (`insert into <table> (<columns>) values (?, ...)`) or, in update mode, batch updates.
- Optionally the read data are also written into a CSV file (backup), or only into a CSV file without writing into a table.
- The job waits in the component until the transfer is finished and logs the progress at a fixed interval.

## Installation

The repository does not contain a ready-to-use component. Either:

- download the built component from the author's website (see the link in the [README](../README.md)), or
- build it yourself with Maven: `mvn clean install`. The `install` phase assembles the components and copies them into the folder defined by the property `custom_component_folder` in your `~/.m2/settings.xml`. Use `-DskipTests` if the tests cannot reach their databases.

Then register the folder in Talend Studio: **Window → Preferences → Talend → Components → User component folder**, and restart the Studio or reload the palette.

![User component folder in Talend Studio preferences](setup_talend_custom_components.png)

*Talend Studio preferences, page Talend → Components: the field "User component folder" points to the folder containing the component folders.*

## Prerequisites

- **Two separate connection instances.** Source and target must be different connection components, even if both point to the same database. Using the same connection component for both fails with *"Source connection cannot be the same as used for the target!"*.
- **Target connection must not be read-only.**
- **The target table must exist.** The component does not create tables.
- **JDBC driver** of the source and target database is provided by the connection components.

## Quick start

Copy table `sales.orders` from a source database into the table `staging.orders` of a target database:

1. Place a connection component for the source (e.g. `tDBConnection_1`) and one for the target (e.g. `tDBConnection_2`).
2. Connect them with **OnSubjobOk** to `tDBTableTransfer_1`.
3. Settings of `tDBTableTransfer_1`:
   - Source connection: `tDBConnection_1`
   - Target connection: `tDBConnection_2`
   - Source table: `"sales.orders"`
   - Target table: `"staging.orders"`
   - all other settings: default
4. Run the job. After the run, `((Integer) globalMap.get("tDBTableTransfer_1_NB_INSERTS"))` contains the number of written rows.

With the default settings the transfer fails before writing anything if the column names of source and target differ (see [Column mapping rules](#column-mapping-rules)), and it closes both connections at the end (see *Close connections*).

## Basic settings

The column *Input* names the kind of field:

| Input | Meaning |
|---|---|
| **Java code** (type) | Text field. The content is put into the generated job code as a Java expression of the given type: text in double quotes (`"country"`), numbers without. Context variables, `globalMap` values and method calls are possible (`context.my_value`). Optional fields can stay empty. |
| **Component list** | Selection of another component of the job, for example a connection component. |
| **Closed list** | Selection of one of the predefined values. |
| **Table** | List of entries, each with its own columns. The type of each column is given. |
| **Check box** | On or off. |

Check boxes and lists are fixed when the job code is generated and cannot be set by a context variable. Some fields are only visible under the conditions given in their description.

### Connections

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Source connection | `CONNECTION_SOURCE` | Component list | – | Connection component used to read. Any database with a JDBC driver. |
| Target connection | `CONNECTION_TARGET` | Component list | – | Connection component used to write. Hidden in backup-only mode. |
| Close connections | `CLOSE_CONNECTIONS` | Check box | **true** | Closes the source and the target connection after the transfer. **Switch this off** if the connections are used afterwards: within an iteration (otherwise the second iteration fails with *"Source connection is already closed!"*), with an external commit, or for further components. |

### Source

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Self defined source query | `USE_QUERY` | Check box | false | If checked, the source is the query in *Query*. Otherwise the source is a table. |
| Query | `SOURCE_QUERY` | Java code (String, SQL editor) | – | Source query. A trailing `;` is removed. Column names (or aliases) of the query are used for the mapping. |
| Source table | `SOURCE_TABLE` | Java code (String) | – | Source table, optionally as `schema.table`. Without a schema, the component takes the schema/database from the source connection component (if it publishes one). |
| Source table where clause | `SOURCE_WHERE` | Java code (String) | – | Filter for the generated query. The keyword `where` is added automatically unless the text already starts with lowercase `where`. Write the condition without the keyword (or with lowercase `where`); `WHERE` in capitals leads to `where WHERE ...`. |

### Target

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Target table | `TARGET_TABLE` | Java code (String) | – | Target table, optionally as `schema.table`. Without a schema the component uses the schema published by the connection component (global variable `tableschema_<connection>`) or else the current schema of the target connection. |
| Strict field mapping | `STRICT_FIELD_MAPPING` | Check box | **true** | Every target column must have a source column **and** every source column must have a target column. Otherwise the transfer stops before writing. See [Column mapping rules](#column-mapping-rules). |
| Strict field mapping for source fields | `STRICT_SOURCE_FIELD_MAPPING` | Check box | false | Only visible if *Strict field mapping* is off. Every source column must have a target column; target columns without a source column are allowed. |
| Allow mapping of fields with slash replaced | `ALLOW_TOLERANT_FIELD_MAPPING` | Check box | true | Before comparing names, `/` and spaces are replaced by `_` (e.g. source column `net/gross` matches target column `net_gross`). |
| Only Update, No Insert | `ONLY_UPDATE_NO_INSERT` | Check box | false | Executes `update <table> set <non-key columns> = ? where <key columns> = ?` instead of inserts. The key is the primary key of the target table, or its first unique index if there is no primary key. If the target table has no key, or the key columns are excluded, the transfer stops with an error before anything is written (versions before this check generated an `update` without `where` clause and overwrote all rows). |
| Truncate target table | `TARGET_TRUNCATE` | Check box | false | Truncates the target table before the transfer. Hidden in update mode. **The generic component executes `truncate table <table> immediate`**, which is DB2 syntax and fails on most other databases. For other databases use a specific variant, or truncate with a `tDBRow` component before. |

### Column handling

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Trim text values | `TRIM_TEXT_VALUES` | Check box | false | Removes leading and trailing whitespace from text values read from the source. |
| Remove none-UTF8 characters in char typed field content read from source | `REMOVE_NONE_UTF8_CHARACTERS` | Check box | false | Removes characters outside the Unicode Basic Multilingual Plane (4-byte UTF-8 characters such as emojis). Useful for targets that only accept 3-byte UTF-8 (e.g. MySQL `utf8`/`utf8mb3`). **Only works for columns mapped to the Java type `String`** in the *Custom Type Mapping* (advanced settings). |
| Enable exclude columns | `ALLOW_EXCLUDE_COLUMNS` | Check box | false | Shows the table *Source or Target Columns to Exclude*. |
| Source or Target Columns to Exclude | `EXCLUDE_COLUMNS` | Table: *Column* Java code (String) | – | Column names (case-insensitive) that are not written. The column is removed from the insert/update statement, so the database default applies (typical use: auto-increment or identity columns). In strict mode an excluded source column without target column does not cause an error. The source query itself is **not** changed (it is still `select *`). An exclusion is ignored if the same column has a fixed value. |
| Enable columns with fixed values | `ALLOW_FIXED_COLUMN_VALUES` | Check box | false | Shows the table *Columns with fixed values*. |
| Columns with fixed values | `FIXED_COLUMN_VALUES` | Table: *Column* Java code (String), *Value* Java code (any type) | – | Additional target columns with a value that is the same for all rows. *Column*: target column name. *Value*: Java expression, evaluated **once** at the start of the component (e.g. `context.load_id`, `TalendDate.getCurrentDate()`). Empty value means `null`. A fixed value is only used if the source does not deliver a column with the same name: if it does, the source value wins. Use a self-defined query without that column in this case. |

### Error handling

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Die on error | `DIE_ON_ERROR` | Check box | true | If checked, the first read or write error stops the transfer, rolls back the uncommitted data and throws an exception in the job. If unchecked, a failing write batch is skipped and the transfer continues; the component finishes without exception and sets `SUCCESSFUL` to false. See [Error handling](#error-handling). |

### Backup file

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Backup Data in File | `BACKUP_DATA` | Check box | false | Writes all read rows into a CSV file in addition to the target table. |
| Only backup in file, no inserts in target table | `BACKUP_DATA_ONLY` | Check box | false | Only visible with *Backup Data in File*. Writes only the file: no target connection, no target table, no truncate. |
| Backup File or Directory | `BACKUP_FILE` | Java code (String, file path) | – | Absolute path. If the path is an existing directory or ends with `/`, the file name is `<target table>.csv` in this directory. **In backup-only mode always give a file path**: the directory variant needs the target table name, which is not available in this mode. Missing parent directories are created. |
| Backup file char set | `BACKUP_FILE_CHARSET` | Java code (String) | `"UTF-8"` | Character encoding of the file. |
| Write header | `BACKUP_FILE_WRITE_HEADER` | Check box | false | Writes a first line with the column names (lowercase, as delivered by the source, plus fixed-value columns). |
| Field Quote Char | `FIELD_ENCLOSURE` | Java code (String) | `"\""` | Character around text and date values. |
| Use Quoting for all types | `USE_QUOTING_FOR_ALL` | Check box | false | Also quotes numbers and booleans. |
| Line End Characters | `LINE_END` | Java code (String) | `"\n"` | Line delimiter. |
| Null Value Replacement (incl. quote char if necessary) | `NULL_REPLACEMENT` | Java code (String) | `"\\N"` | Text written for `null` values. Written without quotes; include them here if needed. |
| Field Separator | `FIELD_SEPARATOR` | Java code (String) | `";"` | Delimiter between values. |
| Export boolean as number | `EXPORT_BOOL_AS_NUMBER` | Check box | false | Writes booleans as `1`/`0` instead of `true`/`false`. |

### Measurement

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Measure time range (min/max Date) | `MEASURE_TIME_RANGE` | Check box | false | Tracks the minimum and maximum of a date column while reading. |
| Time range column | `TIME_RANGE_COLUMN` | Java code (String) | – | Name of a source column (case-insensitive). Values must arrive as `java.util.Date` (incl. `java.sql.Date`/`Timestamp`) or `Long`; other types are ignored. Result in `TIME_RANGE_START` / `TIME_RANGE_END`. Typical use: remember the loaded period for the next delta load. |
| Measure value range (min/max value) | `MEASURE_VALUE_RANGE` | Check box | false | Tracks the minimum and maximum of a column while reading. |
| Value range column | `VALUE_RANGE_COLUMN` | Java code (String) | – | Name of a source column. Numbers are compared numerically, strings alphabetically. Result as String in `VALUE_RANGE_START` / `VALUE_RANGE_END`. Must be a different column than the time range column. |

## Advanced settings

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Log interval in seconds | `LOG_INTERVAL` | Java code (number) | 5 | Interval for progress messages and for checking whether the transfer has finished. Every transfer takes at least about one interval, so use `1` when iterating over many small tables. `0` switches the progress messages off (the check then runs every second). |
| Enable check target connection while idle | `ENABLE_CHECK_CONNECTION` | Check box | false | While the source query is still running and no row has arrived yet, the component executes a statement on the target connection every log interval. Prevents the target connection from being dropped by timeouts or firewalls during long source queries. Needs a log interval > 0. |
| Statement to simply test the connection (must be something very cheap!) | `CHECK_CONNECTION_STATEMENT` | Java code (String) | `"select 1"` | The keep-alive statement. Use a statement valid for the target database (e.g. `"select 1 from dual"` for Oracle, `"select 1 from sysibm.sysdummy1"` for DB2). |
| Source select fetch size | `SOURCE_FETCHSIZE` | Java code (String or Integer) | 10000 | Number of rows the driver fetches per round trip. See [Performance](#performance). |
| Insert Batch size | `TARGET_BATCHSIZE` | Java code (String or Integer) | 10000 | Number of rows per JDBC batch. After each batch the component commits (unless an external commit is used). |
| Use a separate tDBCommit component to commit all at once and do not commit the batches within the transfer | `USE_EXTERNAL_COMMIT_COMPONENT` | Check box | false | No commits by the component. Commit (or roll back) with a commit component on the target connection afterwards. Requires *Close connections* to be off. See [Commit and transaction behaviour](#commit-and-transaction-behaviour). |
| Logout query | `LOG_QUERY_SQL` | Check box | false | Only in the generic component. **Has no effect** in the current version; the source query is always logged at INFO level. |
| Logout insert statement | `LOG_INSERT_SQL` | Check box | false | Only in the generic component. **Has no effect** in the current version; the target statement is always logged at INFO level. |
| Custom Type Mapping | `DB_JAVA_TYPE_MAP` | Table: *DB type* Java code (String), *Java type* closed list | – | Defines how values of a source database type are read. *DB-Type*: type name as reported by the source driver, **in upper case** (e.g. `"NUMBER"`, `"TINYINT"`, `"TIMESTAMPTZ"`). *Java-Type*: BigDecimal, Boolean, Byte, Date, Double, Float, Integer, Long, Short, String, Timestamp, Time. Types not listed are read with `getObject()` and passed as they are. Use it when the target rejects the Java object the source driver delivers. |
| Additional SQL Keywords (comma separated list) | `ADDITIONAL_KEYWORDS` | Java code (String) | – | Extra words that must be quoted as identifiers in the generated SQL, separated by `,`, `;` or `|`. The keywords reported by the JDBC drivers are already known. Use it if a column or table name is a reserved word the driver does not report. |
| Add application name as comment to the statements | `ADD_APPLICATION_NAME_AS_COMMENT` | Check box | **true** | Prefixes the source query and the target statement with `/* ApplicationName=<name> */`, so database monitoring shows which job runs the statement. Switch it off for SAP HANA as source (error *"SQL statement would generate a row count"*). |
| Application name | `APPLICATION_NAME` | Java code (String) | `jobName + "." + currentComponent` | Name used in the comment. |
| Reuse the data model information for further runs | `REUSE_DATA_MODEL` | Check box | false | Keeps the metadata read from the target database in memory (per target table name, for the whole JVM). Speeds up repeated transfers into the same table, e.g. in loops. Changes of the table structure during the job run are then not noticed. |
| Set zero dates as NULL in target table | `SET_ZERO_DATE_TO_NULL` | Check box | false | Converts "zero dates" (MySQL `0000-00-00`) to `null`: both when the source driver throws an error mentioning "zero" and when writing date values before year 1. |
| Ignore errors while reading fields | `IGNORE_READ_FIELD_ERRORS` | Check box | false | If reading a single value fails, the value becomes `null` and a warning is logged instead of stopping the transfer. |

## Column mapping rules

1. The component reads the column names (labels) of the source result set and converts them to lowercase.
2. It reads the columns of the target table from the database metadata.
3. Columns in *Source or Target Columns to Exclude* are removed from the target column list (unless they have a fixed value).
4. Columns in *Columns with fixed values* are added to the source column list.
5. Names are compared case-insensitively. With *Allow mapping of fields with slash replaced*, `/` and spaces count as `_`.
6. Then, depending on the mode:

| Mode | Target column without source column | Source column without target column |
|---|---|---|
| *Strict field mapping* on (default) | error | error (except excluded columns) |
| *Strict field mapping* off, *for source fields* on | column is left out of the statement (database default applies) | error (except excluded columns) |
| both off | column is left out of the statement (database default applies) | ignored |

The check happens when the first row arrives. If the source is empty, no check takes place and nothing is written.

In update mode with non-strict mapping, all key columns of the target table must exist in the source, otherwise the transfer fails.

Values are written with the JDBC setter matching the Java class of the first non-null value of each column (`setString`, `setBigDecimal`, `setTimestamp`, ...). `java.util.Date` values are written as `Timestamp`. `null` is written with `setNull` and the SQL type of the target column.

## Commit and transaction behaviour

- **Default:** if the target connection is not in auto-commit mode, the component commits after every batch. A later error does not undo earlier batches: with *Die on error* only the current, uncommitted batch is rolled back. The target table can therefore contain part of the data after a failed run. Use *Truncate target table* (or a delete before) to make a rerun safe.
- **External commit** (*Use a separate tDBCommit component ...*): the component does not commit. After the component, use a commit component on the target connection (or a rollback component on error). For an all-or-nothing load:
  - switch **Close connections** off, otherwise the connection is closed before your commit component can run;
  - switch auto-commit off in the target connection component;
  - note that the component commits the target connection once when it starts writing (after reading the table metadata). Everything executed on the target connection before, including the truncate of this component, is committed at that point. Only the transferred rows remain uncommitted.
- **Auto-commit connection:** every batch is committed by the database itself; a rollback is not possible.
- **Truncate** is executed on the target connection right before the transfer. Whether it can be rolled back depends on the database.
- The source connection is committed after reading if it is not in auto-commit mode.

## Error handling

| Situation | *Die on error* on | *Die on error* off |
|---|---|---|
| Error in the settings before the start (connection missing, closed or identical, invalid table name, backup file not creatable, truncate failed) | Exception, job fails | Exception, job fails (the setting does not apply here) |
| Error preparing the target (target table not found, mapping error, statement cannot be prepared) | Transfer stops, exception | Transfer stops, no exception, `SUCCESSFUL` = false, `ERROR_MESSAGE` set |
| Error while reading | Rows read so far are still written; then exception | Rows read so far are still written; no exception, `SUCCESSFUL` = false, `ERROR_MESSAGE` set |
| Error in a write batch | Current batch rolled back, transfer stops, exception | **The whole batch is skipped** (not only the failing row), transfer continues, `SUCCESSFUL` = false at the end |
| Error writing the backup file | Transfer stops, exception, file renamed to `.error` | Error is logged and writing continues; rows of the affected block can be missing in the file. `SUCCESSFUL` stays true, so check the log. |

The error message names the failing row number. If the JDBC driver does not tell which row of a batch failed, it names the range of the batch (e.g. *"batch with line numbers 1 - 10000"*). To find a single bad row, temporarily set *Insert Batch size* to 1.

If the component throws an exception, the end of the component is not reached: connections are not closed even with *Close connections*, and the time and value range return values are not set.

## Backup file format

| Aspect | Format |
|---|---|
| Encoding | *Backup file char set* (default UTF-8) |
| Field separator | *Field Separator* (default `;`) |
| Line end | *Line End Characters* (default `\n`) |
| Quoting | Text and date/time values are enclosed in *Field Quote Char* (default `"`). Numbers and booleans are not quoted unless *Use Quoting for all types* is set. |
| `null` | *Null Value Replacement* (default `\N`), without quotes |
| Escaping | `\` becomes `\\`, `"` becomes `\"`. This happens independently of the configured quote character. Line breaks inside values are kept as they are. |
| Date, Timestamp | `yyyy-MM-dd HH:mm:ss` (no fractions of seconds) |
| Time | `HH:mm:ss` |
| BigDecimal | plain notation, no exponent |
| Boolean | `true`/`false`, or `1`/`0` with *Export boolean as number* |
| Other objects | `toString()` of the object. Some drivers deliver `java.time` objects (e.g. `LocalDateTime`), which are then written in ISO format with `T`. Map such types to `Timestamp` in the *Custom Type Mapping* to get the format above. |
| Header | optional, see *Write header* |

The file is first written as `<file>.tmp` and renamed to `<file>` when finished. An existing file with the same name is replaced. If reading or writing failed, the temporary file is renamed to `<file>.error` instead.

With the default settings the file matches MySQL `LOAD DATA INFILE ... FIELDS TERMINATED BY ';' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '\\' LINES TERMINATED BY '\n'`. For other importers, check quoting, escaping and the `null` representation against their documentation.

## Return values

Available after the component has finished (`globalMap.get("<component name>_<NAME>")`). `NB_LINE` and `NB_INSERTS` are also updated during the run at every log interval.

| Name | Type | Content |
|---|---|---|
| `NB_LINE` | Integer | Number of rows read from the source |
| `NB_INSERTS` | Integer | Number of rows sent to the target table (in update mode: update statements; in backup-only mode: rows written into the file). Counts statements, not affected rows: rows ignored by the database are included. With *Die on error* off, rows of skipped batches can be included as well. |
| `SOURCE_QUERY` | String | Query used to read the source (generated or self-defined, without the application name comment) |
| `SOURCE_TABLE` | String | Source table as entered (not set with a self-defined query) |
| `TARGET_TABLE` | String | Target table as entered (not set in backup-only mode) |
| `BACKUP_FILE` | String | Absolute path of the backup file |
| `TIME_RANGE_START` / `TIME_RANGE_END` | Date | Minimum / maximum of the time range column |
| `VALUE_RANGE_START` / `VALUE_RANGE_END` | String | Minimum / maximum of the value range column |
| `SUCCESSFUL` | Boolean | `true` if no error and no skipped batch occurred |
| `ERROR_MESSAGE` | String | Last error message, only set if the transfer was not successful |

## Logging

The component logs with Log4j 2 (logger `de.jlo.talendcomp.tabletransfer.TableTransfer` and the variant classes):

- INFO: the source query, the target statement, truncate, progress (rows read, rows written, rows per second) and the end of the transfer.
- DEBUG: column names and types of the source, type mapping, batch execution, thread states. Enable DEBUG for the logger above to analyse problems.

## Performance

- **Fetch size and batch size** (defaults 10000 each) are a good starting point. Larger values need more memory: the queue between reader and writer holds up to max(fetch size, batch size) rows.
- **PostgreSQL as source:** the PostgreSQL JDBC driver only respects the fetch size if auto-commit is **off** on the source connection. With auto-commit on, it loads the whole result into memory, which can cause an `OutOfMemoryError` for large tables.
- **MySQL/MariaDB as source:** the component automatically switches the statement to streaming mode (row by row); the fetch size has no effect.
- **Indexes and constraints** in the target slow down inserts. For large initial loads consider dropping or disabling them before and recreating them after the transfer.
- **Log interval:** in loops over many small tables, set it to 1 second (see *Log interval in seconds*).
- **Reuse the data model information** saves the metadata lookup when the same target table is loaded repeatedly.

## Scenarios

### Scenario 1: Copy all tables that exist in both databases

A job reads the table names of the source database and of the mirror database, keeps the names existing in both, and transfers each of these tables.

![Mirror tables existing in both databases](tMysqlTableTransfer_scenario_dwh_mirror.png)

*Screenshot taken with `tMysqlTableTransfer`; the generic component is configured the same way.*

Job structure:

1. Two connection components: source (`DWH`) and target (`DWH_MIRROR`), linked with OnSubjobOk.
2. A subjob reads the table names of both databases and joins them in a `tMap`; the common names go into a `tHashOutput`.
3. A subjob `tHashInput → tFlowToIterate → tDBTableTransfer` (link *Iterate*).

Settings of the transfer component:

| Setting | Value |
|---|---|
| Source connection / Target connection | the two connection components |
| Close connections | **off** (the connections are needed in every iteration) |
| Source table | `((String) globalMap.get("row2.tableName"))` |
| Target table | `((String) globalMap.get("row2.tableName"))` |
| Truncate target table | on (only with a specific variant; see [Known limitations](#known-limitations)) |
| Die on error | on |

Close the connections at the end of the job with close components.

### Scenario 2: Export all tables into CSV files

A controller job collects the table names, removes tables that are excluded or already exported, and calls a worker job per table.

![Controller job: collect tables and start the worker per table](tMysqlTableTransfer_export.png)

*Controller job: "collect tables" lists the tables, two `tMap` components remove excluded tables and tables whose file already exists in the export directory, then `tHashInput → iterate → tRunJob` starts the worker for each remaining table.*

![Worker job: export one table](tMysqlTableTransfer_export_worker.png)

*Worker job: one connection component, then the transfer component.*

Settings of the transfer component in the worker:

| Setting | Value |
|---|---|
| Source connection | the connection of the worker |
| Close connections | on (each worker run opens its own connection) |
| Source table | `context.tableName` |
| Backup Data in File | on |
| Only backup in file, no inserts in target table | on (the target connection and target table are hidden) |
| Backup File or Directory | `context.dump_export_dir + context.database + "/" + context.tableName + ".csv"` (a file path, as required in backup-only mode) |
| Export boolean as number | on |

Because the file is first written as `.tmp` and only renamed at the end, the controller can safely treat an existing `.csv` file as "already exported" when the job is restarted.

## Known limitations

- **Truncate in the generic component uses DB2 syntax** (`truncate table <t> immediate`). It fails on most other databases. Use `tMysqlTableTransfer` / `tPostgresqlTableTransfer`, or truncate with a `tDBRow` before the transfer.
- **Update mode needs a key:** *Only Update, No Insert* only works on target tables with a primary key or unique index.
- **No conflict handling** in the generic component: duplicate keys are errors. The MySQL and PostgreSQL variants offer *Ignore* and *Update*.
- **Logout query / Logout insert statement** have no effect.
- **Fixed values do not override source columns** with the same name.
- **Source query is always `select *`** for a source table; excluded columns are still read.
- **Backup directory in backup-only mode** does not work; give a file path.
- The component has no input or output flow; it cannot be used inside a data flow, only as a standalone subjob or in an iteration.

## Troubleshooting

| Message (excerpt) | Cause | Solution |
|---|---|---|
| *Source connection cannot be the same as used for the target!* | Same connection component for source and target | Use two connection components |
| *Source connection is already closed!* / *Target connection is already closed!* | Connection closed by a previous run in an iteration (*Close connections* on) or by a close component | Switch *Close connections* off |
| *Target connection cannot be in read only mode!* | Target connection opened read-only | Change the connection settings |
| *... failed: schema \<name\> not available* | Schema of the target table not found | Give the table as `schema.table` with the correct spelling |
| *Get information about target table: \<schema.table\> not available* | Target table does not exist or wrong spelling/case | Check name and case; create the table |
| *Following target fields does not have a matching source field: ...* | Strict mapping: target column missing in source | Add the column to the source query, exclude it, give it a fixed value, or switch strict mapping off |
| *Following source fields does not have a matching target table field: ...* | Strict mapping: source column not in target | Remove it from a self-defined query, exclude it, or switch strict mapping off |
| *No fields from target matching to a source field!* | No column names in common | Check the names; use aliases in a self-defined query |
| *Update mode can only be used when all primary key fields are part of the source query* | Update mode, key column missing in the source | Add the key columns to the source |
| *Update mode (Only Update, No Insert) is not possible for target table ... because it has no primary key or unique index, or the key fields are excluded* | Update mode on a table without key, or key column in the exclude list | Add a primary key or unique index to the target table, or remove the key column from the exclude list |
| *Execute statement failed sql=truncate table ... immediate* | Generic truncate on a non-DB2 database | See [Known limitations](#known-limitations) |
| *Check target connection with statement ... failed* | Keep-alive statement failed or connection lost | Check the statement syntax for the target database |
| *SQL statement would generate a row count* (SAP HANA) | Comment in front of the query | Switch *Add application name as comment* off |
| *Write into table ... failed in batch with line numbers ...* | Data error in a batch, driver does not report the row | Set *Insert Batch size* to 1 temporarily to find the row |
| `OutOfMemoryError` with a PostgreSQL source | Auto-commit on the source connection, fetch size ignored | Switch auto-commit off in the source connection |
