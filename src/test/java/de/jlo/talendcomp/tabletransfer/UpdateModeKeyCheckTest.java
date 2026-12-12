package de.jlo.talendcomp.tabletransfer;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;

import org.junit.Test;

import de.jlo.datamodel.SQLDataModel;
import de.jlo.datamodel.SQLField;
import de.jlo.datamodel.SQLSchema;
import de.jlo.datamodel.SQLTable;
import de.jlo.datamodel.generator.SQLCodeGenerator;

/**
 * Update mode ("Only Update, No Insert") needs key fields in the target table.
 * Without them the update statement has no where clause and would overwrite all rows.
 * Works on an in-memory table model, no database needed.
 */
public class UpdateModeKeyCheckTest {

	@Test
	public void testTableWithoutKeyIsRejected() throws Exception {
		SQLTable table = createTable(false);
		// documents the reason for the check: the statement has no where clause
		String sql = new SQLCodeGenerator().buildUpdateSQLStatement(table, true).getSQL();
		assertFalse("Expected an update without where clause, got: " + sql, sql.contains("where"));
		try {
			TableTransfer.checkKeyForUpdateMode(table);
			fail("Update mode must be rejected for a table without key fields");
		} catch (Exception e) {
			assertTrue("Unexpected message: " + e.getMessage(), e.getMessage().contains("no primary key or unique index"));
		}
	}

	@Test
	public void testTableWithKeyIsAccepted() throws Exception {
		SQLTable table = createTable(true);
		TableTransfer.checkKeyForUpdateMode(table);
		String sql = new SQLCodeGenerator().buildUpdateSQLStatement(table, true).getSQL();
		assertTrue("Expected a where clause, got: " + sql, sql.contains("where id=?"));
	}

	@Test
	public void testTableWithExcludedKeyIsRejected() throws Exception {
		SQLTable table = createTable(true);
		// this is what an excluded key field leads to
		table.removeSQLField(table.getField("id"));
		try {
			TableTransfer.checkKeyForUpdateMode(table);
			fail("Update mode must be rejected if the key field is removed");
		} catch (Exception e) {
			assertTrue("Unexpected message: " + e.getMessage(), e.getMessage().contains("no primary key or unique index"));
		}
	}

	private static SQLTable createTable(boolean withPrimaryKey) throws Exception {
		SQLDataModel model = new SQLDataModel(createDummyConnection());
		SQLSchema schema = new SQLSchema(model, "test_schema");
		SQLTable table = new SQLTable(model, schema, "test_table");
		SQLField id = new SQLField(model, table, "id");
		id.setPrimaryKey(withPrimaryKey);
		table.addField(id);
		table.addField(new SQLField(model, table, "val"));
		// prevents loading the fields from the (dummy) database
		table.setFieldsLoaded();
		return table;
	}

	/**
	 * The data model only needs an open connection and the driver name.
	 */
	private static Connection createDummyConnection() {
		final DatabaseMetaData metaData = (DatabaseMetaData) Proxy.newProxyInstance(
				UpdateModeKeyCheckTest.class.getClassLoader(),
				new Class<?>[] {DatabaseMetaData.class},
				(proxy, method, args) -> "getDriverName".equals(method.getName()) ? "dummy" : null);
		return (Connection) Proxy.newProxyInstance(
				UpdateModeKeyCheckTest.class.getClassLoader(),
				new Class<?>[] {Connection.class},
				(proxy, method, args) -> {
					switch (method.getName()) {
					case "isClosed": return false;
					case "getMetaData": return metaData;
					default: return null;
					}
				});
	}

}
