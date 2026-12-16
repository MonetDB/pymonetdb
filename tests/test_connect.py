# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0.  If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright 1997 - July 2008 CWI, August 2008 - 2016 MonetDB B.V.

import random

import pymonetdb
import unittest
from tests.util import have_monetdb_version_at_least, test_args


class ConnectionTest(unittest.TestCase):
    dummy_remark = f'pymonetdb_test_remark_{random.random()}'
    dummy_user = 'pymonetdb_test_user'
    dummy_role = 'pymonetdb_test_role'

    def tearDown(self):
        # all connections must have been closed
        remark_available = have_monetdb_version_at_least(11, 51, 0)
        if remark_available:
            with self.connect(client_remark='') as conn, conn.cursor() as c:
                c.execute('SELECT * FROM sys.sessions WHERE remark = %s', [self.dummy_remark])
                self.assertEqual(0, c.rowcount)

    def connect(self, **more_args) -> pymonetdb.Connection:
        args = {'client_remark': self.dummy_remark, **test_args, **more_args}
        return pymonetdb.connect(**args)

    def test_autocommit_off(self):
        with self.connect(autocommit=False) as conn, conn.cursor() as c:
            c.execute("SELECT 42")
            # We expect not to be in autocommit mode.
            # In autocommit mode, rollbacks fail:
            conn.rollback()

    def test_autocommit_on(self):
        with self.connect(autocommit=True) as conn, conn.cursor() as c:
            c.execute("SELECT 42")
            # We expect to be in autocommit mode.
            # In autocommit mode, rollbacks fail
            with self.assertRaisesRegex(pymonetdb.OperationalError, "auto commit"):
                conn.rollback()

    def test_timezone(self):
        minutes_east = 60 + 23
        with self.connect(timezone=minutes_east) as conn, conn.cursor() as c:
            c.execute("SELECT now()")
            now = c.fetchone()[0]
            tz = now.tzname()
            self.assertIn("+01:23", tz)

    def test_replysize(self):
        with self.connect(replysize=99) as conn, conn.cursor() as c:
            self.assertEqual(c.replysize, 99)

    def test_schema(self):
        with self.connect() as conn, conn.cursor() as c:
            c.execute("SELECT current_schema")
            cur = c.fetchone()[0]
            c.execute("SELECT name FROM sys.schemas")
            existing_schemas = [row[0] for row in c.fetchall()]
            for s in existing_schemas:
                schema_to_connect_to = s
                if schema_to_connect_to not in [cur, 'tmp']:
                    break
            else:
                self.fail(f"no suitable schema in {existing_schemas!r}")

        # now try to connect with this schema set
        with self.connect(schema=schema_to_connect_to) as conn, conn.cursor() as c:
            c.execute("SELECT current_schema")
            actual_schema = c.fetchone()[0]
            self.assertEqual(actual_schema, schema_to_connect_to)

    def test_role(self):
        with self.connect() as conn:
            self.drop_test_users_roles(conn)
            try:
                self.actually_test_role(conn)
            finally:
                conn.rollback()
                self.drop_test_users_roles(conn)

    def actually_test_role(self, master_conn: pymonetdb.Connection):
        user = self.dummy_user
        role = self.dummy_role
        password = user
        quser = qid(user)
        qrole = qid(role)
        with self.connect() as master_conn, master_conn.cursor() as c:
            c.execute(f'CREATE USER {quser} WITH PASSWORD %s name %s SCHEMA sys', [password, user])
            c.execute(f'CREATE ROLE {qrole}')
            c.execute(f'GRANT {qrole} to {quser}')
            master_conn.commit()

            with self.connect(user=user, password=password) as user_conn, user_conn.cursor() as uc:
                uc.execute('SELECT current_role')
                current_role = uc.fetchone()[0]
                self.assertNotEqual(current_role, role)

            with self.connect(user=user, password=password, role=role) as user_conn, user_conn.cursor() as uc:
                uc.execute('SELECT current_role')
                current_role = uc.fetchone()[0]
                self.assertEqual(current_role, role)

    def drop_test_users_roles(self, conn):
        with conn.cursor() as c:
            commit = False
            c.execute('SELECT name FROM sys.users WHERE name = %s', [self.dummy_user])
            for row in c.fetchall():
                commit = True
                quser = qid(row[0])
                c.execute(f'ALTER USER {quser} SET SCHEMA sys')
                c.execute(f'DROP USER {quser}')
            c.execute('SELECT name FROM sys.roles WHERE name = %s', [self.dummy_role])
            for row in c.fetchall():
                commit = True
                qrole = qid(row[0])
                c.execute(f'DROP ROLE {qrole}')
            if commit:
                conn.commit()


def qid(s):
    return '"' + s.replace('"', '""') + '"'
