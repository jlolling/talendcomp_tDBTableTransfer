# tPostgresqlTableTransfer

Variant of [tDBTableTransfer](tDBTableTransfer.md) for **PostgreSQL as target database**. The source can be any JDBC database.

> **Applies to:** component version 17.2 (`pom.xml`), code state December 2026.
> This document only describes what differs from the generic component. All other settings, the column mapping, the commit behaviour, the backup file format, the return values and the troubleshooting table are described in [tDBTableTransfer.md](tDBTableTransfer.md) and apply unchanged.

## Differences at a glance

| Topic | tDBTableTransfer | tPostgresqlTableTransfer |
|---|---|---|
| Palette | Databases/DB2 | Databases/PostgreSQL |
| Truncate statement | `truncate table <t> immediate` (DB2 syntax) | `truncate table <t>` |
| Handling of duplicate keys | none (error) | setting *On conflict*: Raise error, Ignore, Update |
| Columns with fixed values | Column, Value | Column, Value, **Usage in insert/update on duplicate** |
| Default schema of the target table | global variable `tableschema_<connection>` | global variable `schema_<connection>` (set by `tPostgresqlConnection`) |
| Logout query / Logout insert statement | present (without effect) | not present |
| Empty fixed value | becomes `null` | not allowed (code generation error), write `null` |

## Additional and changed settings

### On conflict (`ON_CONFLICT`)

Basic settings, closed list with the values `RAISE_ERROR`, `IGNORE` and `UPDATE`, visible when *Only backup in file* and *Only Update, No Insert* are off. Default: **Raise error**.

| Option | Generated statement | Behaviour |
|---|---|---|
| Raise error | `insert into <t> (...) values (...)` | A duplicate key is an error, handled according to *Die on error*. |
| Ignore | `... on conflict (<key columns>) do nothing` | Rows with an existing key are skipped. |
| Update | `... on conflict (<key columns>) do update set <col> = excluded.<col>, ...` | Rows with an existing key update all non-key columns of the existing row. |

Rules:

- Requires **PostgreSQL 9.5 or later** (`ON CONFLICT` clause).
- The key columns are the primary key of the target table or, if there is none, the columns of its first unique index. Conflicts on other unique constraints are not covered and still raise an error.
- If the table has neither a primary key nor a unique index, no `on conflict` clause is generated; with *Update* a warning is logged.
- If all written columns belong to the key, *Update* behaves like *Ignore* (`do nothing`), because there is nothing to update.
- `NB_INSERTS` counts all sent rows, including ignored or updated ones.

Example with *Update*, target table `staging.orders` (primary key `id`), source columns `id, customer, amount` and the fixed value column `load_id`:

```sql
insert into staging.orders (id,customer,amount,load_id)
 values (?,?,?,?)
 on conflict (id) do update set
	customer = excluded.customer,
	amount = excluded.amount,
	load_id = ?
```

### Columns with fixed values: Usage in insert/update on duplicate (`FIXED_COLUMN_VALUES` → `USAGE_TYPE`)

Additional column in the table *Columns with fixed values*. Decides in which part of the statement a fixed value is used. Default: **Insert+Update**.

| Option | Value used in the `insert` part | Value used in the `do update set` part |
|---|---|---|
| Insert+Update | yes | yes |
| Only For Insert | yes | no (an existing row keeps its value) |
| Only For Update | no (the column gets its database default when inserted) | yes |

Typical use: a column `created_at` with *Only For Insert* and a column `updated_at` with *Insert+Update*.

The usage type only matters with *On conflict* = *Update*. With *Only Update, No Insert* every fixed value is used as *Only For Update*, whatever is selected.

The *Value* must not be empty: write `null` for a null value.

### Truncate target table

Executes `truncate table <target table>`. In PostgreSQL `TRUNCATE` is transactional and takes an exclusive lock on the table until the transaction ends. With an auto-commit target connection it is committed at once; otherwise it is committed together with the first commit of the transfer (see [Commit and transaction behaviour](tDBTableTransfer.md#commit-and-transaction-behaviour)).

### Target table without schema

If the target table is given without schema, the component uses the schema configured in the target `tPostgresqlConnection` (global variable `schema_<connection>`). If none is set, it uses the current schema of the connection (first entry of the `search_path`, usually `public`).

### Target connection

The list offers all connection components of the job. The target connection must be a PostgreSQL connection (e.g. `tPostgresqlConnection`, or `tDBConnection` with PostgreSQL). The source can be any connection.

## PostgreSQL-specific notes

- **PostgreSQL as source:** switch auto-commit **off** in the source connection. Only then does the PostgreSQL JDBC driver respect the *Source select fetch size*; with auto-commit on it loads the whole table into memory.
- **Names with upper case:** the component quotes a table or column name only if it is a keyword or contains special characters. Tables or columns created with quoted upper-case names (e.g. `"Orders"`) can therefore not be addressed reliably. Use lowercase names in the target, or test the case first.
- **Keep-alive statement:** the default `select 1` is valid for PostgreSQL.

## Example

![Job design with tPostgresqlTableTransfer](tPostgresqlTableTransfer_job_design.png)

*Job: connection `source` → connection `target` → `tPostgresqlTableTransfer_1`, linked with OnSubjobOk. Basic settings: Source connection `tPostgresqlConnection_2 - source`, Target connection `tPostgresqlConnection_3 - target`, Close connections on, Source table `"history_data.navi_product_clouds"`, Target table `"vts_transfer.navi_product_clouds"`, Truncate target table on, On conflict `Ignore`, Log interval 5, Die on error on.*

This job copies one table once and then closes both connections. In an iteration, switch *Close connections* off (see [Scenario 1](tDBTableTransfer.md#scenario-1-copy-all-tables-that-exist-in-both-databases)).

Note: with *Truncate target table* on, the target is empty when the transfer starts, so *On conflict* only matters if the source itself contains duplicate keys.
