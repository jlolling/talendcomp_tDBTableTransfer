# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Talend components to transfer tables or queries quickly from one database to another (generic, MySQL, PostgreSQL editions).
User-facing behaviour and parameters are described in `README.md` and the manuals in `doc/`.

## Build

```bash
mvn clean install                      # test, assemble component(s), copy them to ${custom_component_folder}
mvn test -Dtest=SomeTest#someMethod   # single test class or method
```

Java 17 (`release` in the compiler plugin; needs Talend 8 or Talaxie); `cimt-talendcomp-maven-plugin` 5.2.1: the components are assembled in the phase `install`, `mvn package` only builds the jar. `custom_component_folder` is defined in `~/.m2/settings.xml`.
These tests reference local paths, servers or credentials on the author's machine and will likely fail elsewhere: `PostgresqlTableTransferTest`. Use `-DskipTests` when they are unavailable.
Since 17.4 a unique index is recognized with every numeric type of `NON_UNIQUE` (Oracle returns no `Integer`): a target table with a unique index and no primary key gets its key from that index on Oracle too.

## Structure

- `src/main/java` (`de.jlo.datamodel`, `de.jlo.datamodel.ext`, `de.jlo.datamodel.generator`, `de.jlo.talendcomp.tabletransfer`): the runtime library. Generated job code calls these classes by fully qualified name.
- `src/main/components/<Name>/`: `<Name>_java.xml` (descriptor), `*.javajet` (code-generation templates), `<Name>_messages.properties` (labels, `LONG_NAME` required) and the icon. A parameter change usually touches all three plus the library.
- Components: tDBTableTransfer, tMysqlTableTransfer, tPostgresqlTableTransfer. Each has its own plugin `<execution>` in `pom.xml`.
- Generated at `install`, do not hand-edit: the `<IMPORTS>` block and HEADER `VERSION`/`RELEASE_DATE` in `_java.xml`, and jars in the component folders. Bump the version in `pom.xml`.
- `de.jlo.datamodel` is a copy, not a shared artifact. Diverged copies exist in talendcomp_tDBMergeELT, talendcomp_tDBTableTransfer and talendcomp_tOracleMergeELT; a fix there may be needed in the siblings too.
