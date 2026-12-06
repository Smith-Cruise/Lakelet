"""Verify catalog entries and S3 objects after Lakelet DDL against Moto."""

import os
import subprocess
import unittest
from uuid import uuid4

from provision import BUCKET, REPO_ROOT, client


class GlueDdlTest(unittest.TestCase):
    def setUp(self):
        self.db = "ddl_" + uuid4().hex
        self.schema = f"moto_glue.{self.db}"
        self.glue, self.s3 = client("glue"), client("s3")

    def query(self, sql, *, error=None):
        binary = os.environ.get("LAKELET_BIN", REPO_ROOT / "target/debug/lakelet")
        config = REPO_ROOT / "integration-tests/lakelet-integration.toml"
        result = subprocess.run([binary, "--config", config, "--command", sql],
                                capture_output=True, text=True)
        if error:
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(error, result.stderr + result.stdout)
        else:
            self.assertEqual(result.returncode, 0, result.stderr)
        return result.stderr

    def put(self, key):
        self.s3.put_object(Bucket=BUCKET, Key=f"{self.db}/{key}", Body=b"test")
        self.addCleanup(self.s3.delete_object, Bucket=BUCKET, Key=f"{self.db}/{key}")

    def files(self):
        objects = self.s3.list_objects_v2(Bucket=BUCKET, Prefix=f"{self.db}/")
        return {entry["Key"].removeprefix(f"{self.db}/") for entry in objects.get("Contents", [])}

    def table(self, name, kind, location=None):
        table = {"Name": name, "TableType": kind}
        if location is not None:
            table["StorageDescriptor"] = {"Location": location}
        self.glue.create_table(DatabaseName=self.db, TableInput=table)

    def test_schema_location_and_drop_table(self):
        self.query(f"CREATE SCHEMA {self.schema}")
        self.assertFalse(self.glue.get_database(Name=self.db)["Database"].get("LocationUri"))
        self.query(f"DROP SCHEMA {self.schema}")
        self.query(f"CREATE SCHEMA {self.schema} WITH (LOCATION = '/hive/data/web')")
        self.query(f"CREATE SCHEMA IF NOT EXISTS {self.schema} WITH (LOCATION = '/other')")
        self.assertEqual(self.glue.get_database(Name=self.db)["Database"]["LocationUri"], "/hive/data/web")

        for name, kind in [("orders", "MANAGED_TABLE"), ("orders_external", "EXTERNAL_TABLE")]:
            self.put(f"{name}/data")
            self.table(name, kind, f"s3://{BUCKET}/{self.db}/{name}")

        self.query(f"DROP SCHEMA IF EXISTS {self.schema} RESTRICT", error="not empty")
        self.table("v", "VIRTUAL_VIEW", f"s3://{BUCKET}/{self.db}/orders")
        self.query(f"DROP TABLE IF EXISTS {self.schema}.v", error="VIRTUAL_VIEW")
        self.query(f"DROP VIEW IF EXISTS {self.schema}.orders", error="MANAGED_TABLE")
        self.query(f"DROP VIEW {self.schema}.v")
        with self.assertRaises(self.glue.exceptions.EntityNotFoundException):
            self.glue.get_table(DatabaseName=self.db, Name="v")
        self.assertIn("orders/data", self.files())
        self.query(f"DROP VIEW {self.schema}.v", error="EntityNotFoundException")
        self.query(f"DROP VIEW IF EXISTS {self.schema}.v")
        self.query(f"DROP TABLE {self.schema}.orders")
        self.query(f"DROP TABLE IF EXISTS {self.schema}.orders")
        self.query(f"DROP TABLE {self.schema}.orders_external")
        self.table("inaccessible", "MANAGED_TABLE", "unsupported://storage/table")
        self.query(f"DROP TABLE {self.schema}.inaccessible", error="unsupported storage scheme")
        self.assertEqual(self.glue.get_tables(DatabaseName=self.db)["TableList"], [])
        self.assertEqual(self.files(), {"orders_external/data"})
        self.query(f"DROP SCHEMA {self.schema}")
        self.query(f"DROP SCHEMA IF EXISTS {self.schema} CASCADE")

    def test_drop_schema_cascade(self):
        location = f"s3://{BUCKET}/{self.db}"
        self.query(f"CREATE SCHEMA {self.schema} WITH (LOCATION = '{location}/schema')")
        self.table("v", "VIRTUAL_VIEW")
        self.query(f"DROP TABLE {self.schema}.v", error="VIRTUAL_VIEW")
        self.query(f"DROP SCHEMA {self.schema}", error="not empty")
        self.table("orders", "MANAGED_TABLE", f"{location}/managed")
        self.table("ext", "EXTERNAL_TABLE", f"{location}/schema/external")
        for key in ["managed/part/data", "schema/external/data", "schema/keep", "managed_other/data"]:
            self.put(key)

        self.query(f"DROP SCHEMA {self.schema} CASCADE")
        with self.assertRaises(self.glue.exceptions.EntityNotFoundException):
            self.glue.get_database(Name=self.db)
        self.assertEqual(self.files(), {"schema/external/data", "schema/keep", "managed_other/data"})

        self.query(f"CREATE SCHEMA {self.schema} WITH (LOCATION = '{location}/empty')")
        self.put("empty/")
        self.query(f"DROP SCHEMA {self.schema} RESTRICT")
        self.assertNotIn("empty/", self.files())
