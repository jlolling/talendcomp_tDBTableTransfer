# tMysqlTableTransfer

Variant of [tDBTableTransfer](tDBTableTransfer.md) for **MySQL or MariaDB as target database**. The source can be any JDBC database.

> **Applies to:** component version 17.2 (`pom.xml`), code state December 2026.
> This document only describes what differs from the generic component. All other settings, the column mapping, the commit behaviour, the backup file format, the return values and the troubleshooting table are described in [tDBTableTransfer.md](tDBTableTransfer.md) and apply unchanged.

## Differences at a glance

| Topic | tDBTableTransfer | tMysqlTableTransfer |
|---|---|---|
| Palette | Databases/DB2 | Databases/MySQL |
| Truncate statement | `truncate table <t> immediate` (DB2 syntax) | `truncate table <t>` |
| Disable unique checks during the load | – | setting *Disable keys while importing* |
| Handling of duplicate keys | none (error) | setting *On conflict*: Raise error, Ignore, Update |
| Columns with fixed values | Column, Value | Column, Value, **Usage in insert/update on duplicate** |
| Default of *Export boolean as number* | false | **true** |
| Default schema of the target table | global variable `tableschema_<connection>` | global variable `db_<connection>` (database of the `tMysqlConnection`) |
| Logout query / Logout insert statement | present (without effect) | not present |
| Empty fixed value | becomes `null` | not allowed (code generation error), write `null` |

## Additional and changed settings

### Disable keys while importing (`TARGET_DISABLE_KEYS`)

Basic settings, check box, default **false**. Only effective if *On conflict* is *Raise error* and *Only Update, No Insert* is off.

- Executes `SET UNIQUE_CHECKS = 0` on the target connection before the transfer and `SET UNIQUE_CHECKS = 1` at the end of the component.
- This speeds up large loads into InnoDB tables with unique secondary indexes.
- Duplicates of the **primary key** are still detected. Duplicates in **other unique indexes** may not be detected at all and can remain in the table. Only use this option if the source data are known to be free of such duplicates.
- The setting applies to the session of the target connection. If the component fails with an exception, the end of the component is not reached and unique checks stay off for this connection. Close the connection or execute `SET UNIQUE_CHECKS = 1` in the error path if the connection is used further.
- Foreign key checks are not affected.

### On conflict (`ON_CONFLICT`)

Basic settings, closed list with the values `RAISE_ERROR`, `IGNORE` and `UPDATE`, visible when *Only backup in file* and *Only Update, No Insert* are off. Default: **Raise error**.

| Option | Generated statement | Behaviour |
|---|---|---|
| Raise error | `insert into <t> (...) values (...)` | A duplicate key is an error, handled according to *Die on error*. |
| Ignore | `insert ignore into <t> (...) values (...)` | Rows that violate a primary key or unique index are skipped. |
| Update | `insert into <t> (...) values (...) on duplicate key update <col> = values(<col>), ...` | Rows that violate a primary key or unique index update the non-key columns of the existing row. |

Rules:

- **Ignore** uses MySQL `INSERT IGNORE`. MySQL then also turns other errors into warnings, for example values that do not fit into a column or `null` in a `NOT NULL` column: such values are adjusted silently instead of failing. Use *Update* or *Raise error* if this is not acceptable.
- **Update** applies to every primary key or unique index of the table (MySQL decides which one is violated). The columns of the primary key (or, without primary key, of the first unique index) are not part of the `update` part.
- If all written columns belong to the key, no `on duplicate key update` part is generated and a duplicate raises an error.
- MySQL 8.0.20 and later report the `VALUES()` function in `on duplicate key update` as deprecated (warning only, the statement still works). MariaDB supports it without warning.
- `NB_INSERTS` counts all sent rows, including ignored or updated ones.

Example with *Update*, target table `staging.orders` (primary key `id`), source columns `id, customer, amount` and the fixed value column `load_id`:

```sql
insert into staging.orders (id,customer,amount,load_id)
 values(?,?,?,?)
 on duplicate key update
	customer = values(customer),
	amount = values(amount),
	load_id = ?
```

### Columns with fixed values: Usage in insert/update on duplicate (`FIXED_COLUMN_VALUES` → `USAGE_TYPE`)

Additional column in the table *Columns with fixed values*. Decides in which part of the statement a fixed value is used. Default: **Insert+Update**.

| Option | Value used in the `insert` part | Value used in the `on duplicate key update` part |
|---|---|---|
| Insert+Update | yes | yes |
| Only For Insert | yes | no (an existing row keeps its value) |
| Only For Update | no (the column gets its database default when inserted) | yes |

Typical use: a column `created_at` with *Only For Insert* and a column `updated_at` with *Insert+Update*.

The usage type only matters with *On conflict* = *Update*. With *Only Update, No Insert* every fixed value is used as *Only For Update*, whatever is selected.

The *Value* must not be empty: write `null` for a null value.

### Truncate target table

Executes `truncate table <target table>`. In MySQL `TRUNCATE` cannot be rolled back and commits an open transaction (implicit commit). It also resets `AUTO_INCREMENT` counters. It fails if the table is referenced by a foreign key of another table.

### Export boolean as number

Same function as in the generic component, but the default is **true**: booleans are written as `1`/`0` into the backup file, as MySQL `LOAD DATA` expects for `BOOLEAN`/`TINYINT(1)` columns.

### Target table without schema

If the target table is given without database name, the component uses the database configured in the target `tMysqlConnection` (global variable `db_<connection>`). If none is set, it uses the current database of the connection.

### Target connection

The list offers all connection components of the job. The target connection must be a MySQL or MariaDB connection. The source can be any connection.

## MySQL-specific notes

- **MySQL or MariaDB as source:** the component switches the source statement to streaming mode automatically; rows are read one by one and the *Source select fetch size* has no effect. This keeps memory usage low even for very large tables.
- **Zero dates** (`0000-00-00`, `0000-00-00 00:00:00`) in a MySQL source: switch on *Set zero dates as NULL in target table* (advanced settings), or add `zeroDateTimeBehavior=CONVERT_TO_NULL` (Connector/J 8 and later; `convertToNull` in 5.x) to the JDBC parameters of the source connection.
- **`utf8` (utf8mb3) target columns** cannot store 4-byte characters such as emojis. Either use `utf8mb4` in the target, or map the text types of the source to `String` in the *Custom Type Mapping* and switch on *Remove none-UTF8 characters ...*.
- **Batch performance:** the MySQL driver sends a batch as a single multi-row insert only if the target connection has the JDBC parameter `rewriteBatchedStatements=true`. Without it, each row is a separate round trip.

## Example

![Mirror all tables existing in both databases](tMysqlTableTransfer_scenario_dwh_mirror.png)

*Job: connections `DWH` and `DWH_MIRROR`; a subjob finds the fact tables existing in both databases (two input components joined in `tMap`, result in `tHashOutput`); a subjob `tHashInput → tFlowToIterate → transfer table` copies each table. Basic settings of the transfer component: Source connection `tMysqlConnection_1 - DWH`, Target connection `tMysqlConnection_2 - DWH_MIRROR`, Close connections **off**, Source table and Target table `((String) globalMap.get("row2.tableName"))`, Truncate target table on, Disable keys while importing on, Log interval 5, Die on error on.*

Details of this scenario: [tDBTableTransfer.md, Scenario 1](tDBTableTransfer.md#scenario-1-copy-all-tables-that-exist-in-both-databases).
