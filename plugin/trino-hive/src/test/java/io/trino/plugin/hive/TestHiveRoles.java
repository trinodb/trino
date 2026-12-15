/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.hive;

import io.trino.Session;
import io.trino.spi.security.Identity;
import io.trino.spi.security.SelectedRole;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.testing.TestingNames.randomNameSuffix;

public class TestHiveRoles
        extends AbstractTestHiveRoles
{
    public TestHiveRoles()
    {
        super(false);
    }

    @Test
    public void testUnprivilegedUserDeniedTableOperations()
    {
        Session admin = createAdminSession();
        Session alice = createUserSession("alice");
        Session bob = createUserSession("bob");

        String table = "alice_acl_denied_" + randomNameSuffix();
        String ctasTable = "bob_acl_ctas_" + randomNameSuffix();

        assertUpdate(alice, "CREATE TABLE %s (month bigint, day bigint) WITH (partitioned_by = ARRAY['day'])".formatted(table));
        try {
            // Unprivileged user is denied DML, DDL, and metadata visibility on another owner's table
            assertQueryFails(bob, "SELECT * FROM " + table, "Access Denied: Cannot select from table tpch\\." + table);
            assertQueryFails(bob, "SELECT * FROM \"%s$partitions\"".formatted(table), "Access Denied: Cannot select from table tpch\\." + table + "\\$partitions");
            assertQueryFails(bob, "INSERT INTO %s VALUES (3, 22)".formatted(table), "Access Denied: Cannot insert into table tpch\\." + table);
            assertQueryFails(bob, "UPDATE %s SET month = 3, day = 22".formatted(table), "Access Denied: Cannot update columns \\[month, day\\] in table tpch\\." + table);
            assertQueryFails(bob, "DELETE FROM %s WHERE day = 4".formatted(table), "Access Denied: Cannot delete from table tpch\\." + table);
            assertQueryFails(bob, "CREATE TABLE %s AS SELECT * FROM %s".formatted(ctasTable, table), "Access Denied: Cannot select from table tpch\\." + table);
            assertQueryFails(bob, "SHOW COLUMNS FROM " + table, "Access Denied: Cannot show columns of table tpch\\." + table);
            assertQueryFails(bob, "SHOW STATS FOR " + table, "Access Denied: Cannot select from table tpch\\." + table);
            assertQueryFails(bob, "ALTER TABLE %s ADD COLUMN year bigint".formatted(table), "Access Denied: Cannot add a column to table tpch\\." + table);
            assertQueryFails(bob, "DROP TABLE " + table, "Access Denied: Cannot drop table tpch\\." + table);
            assertQueryFails(bob, "ALTER TABLE %s SET AUTHORIZATION bob".formatted(table), "Access Denied: Cannot set authorization for table tpch\\." + table + " to USER bob");
            assertQueryReturnsEmptyResult(bob, "SELECT * FROM information_schema.columns WHERE table_name = '%s'".formatted(table));
        }
        finally {
            assertUpdate(admin, "DROP TABLE IF EXISTS " + ctasTable);
            assertUpdate(admin, "DROP TABLE IF EXISTS " + table);
        }
    }

    @Test
    public void testTablePrivilegeGrantRevokeAndAuthorization()
    {
        Session admin = createAdminSession();
        Session alice = createUserSession("alice");
        Session bob = createUserSession("bob");

        String table = "alice_acl_grants_" + randomNameSuffix();
        String ctasTable = "bob_acl_ctas_" + randomNameSuffix();

        assertUpdate(alice, "CREATE TABLE %s (month bigint, day bigint) WITH (partitioned_by = ARRAY['day'])".formatted(table));
        try {
            // GRANT/REVOKE SELECT, INSERT, UPDATE, DELETE, ALL PRIVILEGES
            assertUpdate(alice, "GRANT SELECT ON %s TO USER bob".formatted(table));
            assertQueryReturnsEmptyResult(bob, "SELECT * FROM " + table);
            assertQueryReturnsEmptyResult(bob, "SELECT * FROM \"%s$partitions\"".formatted(table));
            assertQuery(
                    bob,
                    "SHOW COLUMNS FROM " + table,
                    "VALUES ('month', 'bigint', '', ''), ('day', 'bigint', 'partition key', '')");
            assertQuery(
                    bob,
                    "SHOW STATS FOR " + table,
                    "VALUES ('month', 0.0, 0.0, 1.0, NULL, NULL, NULL), ('day', 0.0, 0.0, 1.0, NULL, NULL, NULL), (NULL, NULL, NULL, NULL, 0.0, NULL, NULL)");
            assertQuery(
                    bob,
                    "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = '%s'".formatted(table),
                    "VALUES ('month', 'bigint'), ('day', 'bigint')");
            assertUpdate(bob, "CREATE TABLE %s AS SELECT * FROM %s".formatted(ctasTable, table), 0);
            assertUpdate(bob, "DROP TABLE " + ctasTable);

            assertUpdate(alice, "GRANT SELECT, INSERT ON %s TO USER bob".formatted(table));
            assertUpdate(bob, "INSERT INTO %s VALUES (3, 22)".formatted(table), 1);
            assertQuery(bob, "SELECT * FROM " + table, "VALUES (3, 22)");
            assertQueryFails(bob, "UPDATE %s SET month = 4 WHERE day = 22".formatted(table), "Access Denied: Cannot update columns \\[month\\] in table tpch\\." + table);

            assertUpdate(alice, "GRANT SELECT, UPDATE ON %s TO USER bob".formatted(table));
            assertQueryFails(bob, "UPDATE %s SET month = 4 WHERE day = 22".formatted(table), "Modifying Hive table rows is only supported for transactional tables");

            assertUpdate(alice, "GRANT SELECT, DELETE ON %s TO USER bob".formatted(table));
            assertUpdate(bob, "DELETE FROM " + table);
            assertQueryReturnsEmptyResult(bob, "SELECT * FROM " + table);

            // FileHiveMetastore records "admin" as the privilege grantor, so REVOKE runs as admin here
            assertUpdate(admin, "REVOKE ALL PRIVILEGES ON %s FROM USER bob".formatted(table));
            assertQueryFails(bob, "SELECT * FROM " + table, "Access Denied: Cannot select from table tpch\\." + table);

            // Owner can alter and admin can transfer authorization
            assertUpdate(alice, "ALTER TABLE %s ADD COLUMN year bigint".formatted(table));
            assertUpdate(admin, "ALTER TABLE %s SET AUTHORIZATION bob".formatted(table));
            assertUpdate(bob, "DROP TABLE " + table);
        }
        finally {
            assertUpdate(admin, "DROP TABLE IF EXISTS " + ctasTable);
            assertUpdate(admin, "DROP TABLE IF EXISTS " + table);
        }
    }

    @Test
    public void testViewAccessControlWithGrantOption()
    {
        Session admin = createAdminSession();
        Session alice = createUserSession("alice");
        Session bob = createUserSession("bob");
        Session charlie = createUserSession("charlie");

        String table = "alice_acl_view_tbl_" + randomNameSuffix();
        String view = "bob_acl_view_" + randomNameSuffix();

        assertUpdate(alice, "CREATE TABLE %s (month bigint, day bigint) WITH (partitioned_by = ARRAY['day'])".formatted(table));
        try {
            assertQueryFails(bob, "CREATE VIEW %s AS SELECT * FROM %s".formatted(view, table), "Access Denied: Cannot select from table tpch\\." + table);
            assertUpdate(alice, "GRANT SELECT ON %s TO USER bob".formatted(table));
            assertUpdate(bob, "CREATE VIEW %s AS SELECT * FROM %s".formatted(view, table));
            assertQueryReturnsEmptyResult(bob, "SELECT * FROM " + view);
            assertQueryFails(charlie, "SELECT * FROM " + view, "Access Denied: Cannot select from table tpch\\." + view);
            assertUpdate(bob, "GRANT SELECT ON %s TO USER charlie".formatted(view));
            assertQueryFails(charlie, "SELECT * FROM " + view, "Access Denied: View owner does not have sufficient privileges: View owner 'bob' cannot create view that selects from tpch\\." + table);

            assertUpdate(admin, "REVOKE SELECT ON %s FROM USER bob".formatted(table));
            assertUpdate(alice, "GRANT SELECT ON %s TO USER bob WITH GRANT OPTION".formatted(table));
            assertQueryReturnsEmptyResult(charlie, "SELECT * FROM " + view);
            assertQueryFails(charlie, "DROP VIEW " + view, "Access Denied: Cannot drop view tpch\\." + view);
            assertUpdate(bob, "DROP VIEW " + view);
            // Note: REVOKE GRANT OPTION FOR removes the entire privilege on FileHiveMetastore; real HMS behavior is covered by TestGrantRevoke
        }
        finally {
            assertUpdate(admin, "DROP VIEW IF EXISTS " + view);
            assertUpdate(admin, "DROP TABLE IF EXISTS " + table);
        }
    }

    @Test
    public void testShowGrantsScopedToSingleSchema()
    {
        Session admin = createAdminSession();
        Session alice = createUserSession("alice");
        Session bob = createUserSession("bob");

        String schema1 = "grants_schema1_" + randomNameSuffix();
        String schema2 = "grants_schema2_" + randomNameSuffix();
        String table = "shared_table_name_" + randomNameSuffix();

        assertUpdate(admin, "CREATE SCHEMA %s AUTHORIZATION USER alice".formatted(schema1));
        assertUpdate(admin, "CREATE SCHEMA %s AUTHORIZATION USER bob".formatted(schema2));
        try {
            assertUpdate(alice, "CREATE TABLE %s.%s (id bigint)".formatted(schema1, table));
            assertUpdate(bob, "CREATE TABLE %s.%s (id bigint)".formatted(schema2, table));
            assertUpdate(alice, "GRANT SELECT ON %s.%s TO USER bob".formatted(schema1, table));
            assertUpdate(bob, "GRANT INSERT ON %s.%s TO USER alice".formatted(schema2, table));

            assertQuery(
                    bob,
                    "SHOW GRANTS ON %s.%s".formatted(schema1, table),
                    "VALUES ('admin', 'USER', 'bob', 'USER', 'hive', '%s', '%s', 'SELECT', 'NO', NULL)".formatted(schema1, table));
            assertQuery(
                    alice,
                    "SHOW GRANTS ON %s.%s".formatted(schema2, table),
                    "VALUES ('admin', 'USER', 'alice', 'USER', 'hive', '%s', '%s', 'INSERT', 'NO', NULL)".formatted(schema2, table));
        }
        finally {
            assertUpdate(admin, "DROP TABLE IF EXISTS %s.%s".formatted(schema1, table));
            assertUpdate(admin, "DROP TABLE IF EXISTS %s.%s".formatted(schema2, table));
            assertUpdate(admin, "DROP SCHEMA IF EXISTS " + schema1);
            assertUpdate(admin, "DROP SCHEMA IF EXISTS " + schema2);
        }
    }

    @Test
    public void testPublicAndTransitiveCustomRoleGrants()
    {
        Session admin = createAdminSession();
        Session alice = createUserSession("alice");
        Session bob = createUserSession("bob");

        String table = "alice_acl_roles_" + randomNameSuffix();
        String role1 = "acl_role1_" + randomNameSuffix();
        String role2 = "acl_role2_" + randomNameSuffix();

        assertUpdate(alice, "CREATE TABLE %s (month bigint, day bigint)".formatted(table));
        try {
            assertUpdate(alice, "GRANT SELECT ON %s TO ROLE PUBLIC".formatted(table));
            assertQueryReturnsEmptyResult(bob, "SELECT * FROM " + table);
            assertUpdate(admin, "REVOKE SELECT ON %s FROM ROLE PUBLIC".formatted(table));
            assertQueryFails(bob, "SELECT * FROM " + table, "Access Denied: Cannot select from table tpch\\." + table);

            assertUpdate(admin, "CREATE ROLE %s IN hive".formatted(role1));
            assertUpdate(admin, "CREATE ROLE %s IN hive".formatted(role2));
            assertUpdate(admin, "GRANT %s TO USER bob IN hive".formatted(role1));
            assertUpdate(admin, "GRANT %s TO ROLE %s IN hive".formatted(role2, role1));
            assertUpdate(alice, "GRANT SELECT ON %s TO ROLE %s".formatted(table, role2));
            assertQueryReturnsEmptyResult(bob, "SELECT * FROM " + table);
            assertUpdate(admin, "DROP ROLE %s IN hive".formatted(role2));
            assertQueryFails(bob, "SELECT * FROM " + table, "Access Denied: Cannot select from table tpch\\." + table);
        }
        finally {
            assertUpdate(admin, "DROP TABLE IF EXISTS " + table);
            assertUpdate(admin, "DROP ROLE IF EXISTS %s IN hive".formatted(role1));
            assertUpdate(admin, "DROP ROLE IF EXISTS %s IN hive".formatted(role2));
        }
    }

    @Test
    public void testRoleAdminOptionDelegation()
    {
        Session admin = createAdminSession();
        Session alice = createUserSession("alice");
        Session bob = createUserSession("bob");

        String role1 = "deleg_role1_" + randomNameSuffix();
        String role2 = "deleg_role2_" + randomNameSuffix();
        try {
            assertUpdate(admin, "CREATE ROLE %s IN hive".formatted(role1));
            assertUpdate(admin, "CREATE ROLE %s IN hive".formatted(role2));

            // User granted role without admin option cannot delegate it
            assertUpdate(admin, "GRANT %s TO USER alice IN hive".formatted(role1));
            assertQueryFails(alice, "GRANT %s TO USER bob IN hive".formatted(role1), "Access Denied: Cannot grant roles \\[%s] to \\[USER bob]".formatted(role1));

            // Direct and inherited admin option allow delegation
            assertUpdate(admin, "GRANT %s TO USER alice WITH ADMIN OPTION IN hive".formatted(role1));
            assertUpdate(admin, "GRANT %s TO ROLE %s WITH ADMIN OPTION IN hive".formatted(role2, role1));
            assertUpdate(alice, "GRANT %s TO USER bob IN hive".formatted(role1));
            assertUpdate(alice, "GRANT %s TO USER bob IN hive".formatted(role2));
            assertQuery(
                    bob,
                    "SELECT role_name FROM hive.information_schema.applicable_roles WHERE grantee = 'bob'",
                    "VALUES ('public'), ('%s'), ('%s')".formatted(role1, role2));

            // Revoking admin option blocks further delegation while keeping role membership
            assertUpdate(admin, "REVOKE ADMIN OPTION FOR %s FROM USER alice IN hive".formatted(role1));
            assertUpdate(admin, "REVOKE ADMIN OPTION FOR %s FROM ROLE %s IN hive".formatted(role2, role1));
            assertQueryFails(alice, "GRANT %s TO USER charlie IN hive".formatted(role1), "Access Denied: Cannot grant roles \\[%s] to \\[USER charlie]".formatted(role1));
            assertQueryFails(alice, "GRANT %s TO USER charlie IN hive".formatted(role2), "Access Denied: Cannot grant roles \\[%s] to \\[USER charlie]".formatted(role2));
            assertQueryFails(alice, "REVOKE %s FROM USER bob IN hive".formatted(role1), "Access Denied: Cannot revoke roles \\[%s] from \\[USER bob]".formatted(role1));
            assertQuery(
                    alice,
                    "SELECT role_name, is_grantable FROM hive.information_schema.applicable_roles WHERE grantee IN ('alice', '%s')".formatted(role1),
                    "VALUES ('public', 'NO'), ('%s', 'NO'), ('%s', 'NO')".formatted(role1, role2));
        }
        finally {
            assertUpdate(admin, "DROP ROLE IF EXISTS %s IN hive".formatted(role1));
            assertUpdate(admin, "DROP ROLE IF EXISTS %s IN hive".formatted(role2));
        }
    }

    @Test
    public void testSetRoleTableAccessEnforcement()
    {
        Session admin = createAdminSession();
        Session alice = createUserSession("alice");

        String table1 = "set_role_tbl1_" + randomNameSuffix();
        String table2 = "set_role_tbl2_" + randomNameSuffix();
        String role1 = "set_role_tbl_r1_" + randomNameSuffix();
        String role2 = "set_role_tbl_r2_" + randomNameSuffix();

        assertUpdate(alice, "CREATE TABLE %s (id bigint)".formatted(table1));
        assertUpdate(alice, "CREATE TABLE %s (id bigint)".formatted(table2));
        try {
            assertUpdate(admin, "CREATE ROLE %s IN hive".formatted(role1));
            assertUpdate(admin, "CREATE ROLE %s IN hive".formatted(role2));
            assertUpdate(admin, "GRANT %s TO USER bob IN hive".formatted(role1));
            assertUpdate(admin, "GRANT %s TO USER bob IN hive".formatted(role2));
            assertUpdate(alice, "GRANT SELECT, INSERT ON %s TO ROLE %s".formatted(table1, role1));
            assertUpdate(alice, "GRANT SELECT ON %s TO ROLE %s".formatted(table2, role2));

            Session bobAll = sessionWithRole("bob", new SelectedRole(SelectedRole.Type.ALL, Optional.empty()));
            Session bobNone = sessionWithRole("bob", new SelectedRole(SelectedRole.Type.NONE, Optional.empty()));
            Session bobRole1 = sessionWithRole("bob", new SelectedRole(SelectedRole.Type.ROLE, Optional.of(role1)));
            Session bobRole2 = sessionWithRole("bob", new SelectedRole(SelectedRole.Type.ROLE, Optional.of(role2)));

            assertUpdate(bobAll, "INSERT INTO %s VALUES (1)".formatted(table1), 1);
            assertQuery(bobAll, "SELECT * FROM " + table1, "VALUES 1");
            assertQueryReturnsEmptyResult(bobAll, "SELECT * FROM " + table2);

            assertQueryFails(bobNone, "SELECT * FROM " + table1, "Access Denied: Cannot select from table tpch\\." + table1);
            assertQueryFails(bobNone, "INSERT INTO %s VALUES (2)".formatted(table1), "Access Denied: Cannot insert into table tpch\\." + table1);
            assertQueryFails(bobNone, "SELECT * FROM " + table2, "Access Denied: Cannot select from table tpch\\." + table2);

            assertUpdate(bobRole1, "INSERT INTO %s VALUES (2)".formatted(table1), 1);
            assertQuery(bobRole1, "SELECT * FROM " + table1, "VALUES 1, 2");
            assertQueryFails(bobRole1, "SELECT * FROM " + table2, "Access Denied: Cannot select from table tpch\\." + table2);

            assertQueryFails(bobRole2, "SELECT * FROM " + table1, "Access Denied: Cannot select from table tpch\\." + table1);
            assertQueryFails(bobRole2, "INSERT INTO %s VALUES (3)".formatted(table1), "Access Denied: Cannot insert into table tpch\\." + table1);
            assertQueryReturnsEmptyResult(bobRole2, "SELECT * FROM " + table2);
        }
        finally {
            assertUpdate(admin, "DROP TABLE IF EXISTS " + table1);
            assertUpdate(admin, "DROP TABLE IF EXISTS " + table2);
            assertUpdate(admin, "DROP ROLE IF EXISTS %s IN hive".formatted(role1));
            assertUpdate(admin, "DROP ROLE IF EXISTS %s IN hive".formatted(role2));
        }
    }

    private Session sessionWithRole(String user, SelectedRole role)
    {
        return Session.builder(getSession())
                .setIdentity(Identity.forUser(user).withConnectorRole("hive", role).build())
                .build();
    }
}
