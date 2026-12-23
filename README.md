# Component to transfer tables or queries in a fast manner from one database to another.
The source database can by different from the target database.

## Compatibility
The components work with Talend Studio and with [Talaxie](https://talaxie.github.io/) ([talaxie.deilink.fr](https://talaxie.deilink.fr)), the open source alternative to Talend Studio.

## Documentation

- [tDBTableTransfer](doc/tDBTableTransfer.md): generic component for any JDBC target database (main documentation, describes all settings)
- [tMysqlTableTransfer](doc/tMysqlTableTransfer.md): MySQL / MariaDB edition (differences to the generic component)
- [tPostgresqlTableTransfer](doc/tPostgresqlTableTransfer.md): PostgreSQL edition (differences to the generic component)

[Help page to download and install custom components](https://jan-lolling.de/) 

## Important note:

If you use SAP HANA as source you will probably experience the strange error message:

```SAP DBTech JDBC: SQL statement would generate a row count```

This is because a misinterpretation of block comments in the recent HANA versions.
To prevent this: Switch off the option "Add application name as comment to the statements" in the Advanced Settings of the component.
