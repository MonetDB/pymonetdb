# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0.  If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright 1997 - July 2008 CWI, August 2008 - 2016 MonetDB B.V.

import pymonetdb
import unittest
from tests.util import test_args


class ConnectionTest(unittest.TestCase):

    def tearDown(self):
        # all connections must have been closed
        with self.connect() as conn, conn.cursor() as c:
            c.execute('SELECT * FROM sys.sessions')
            self.assertEqual(1, c.rowcount)

    def connect(self, **more_args) -> pymonetdb.Connection:
        args = {**test_args, **more_args}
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
