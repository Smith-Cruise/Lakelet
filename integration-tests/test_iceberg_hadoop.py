"""Local warehouse round trip using a fresh Lakelet process for each command."""

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path


class IcebergHadoopTest(unittest.TestCase):
    def test_restart_version_discovery_and_drop(self):
        binary = os.environ.get(
            "LAKELET_BIN", Path(__file__).resolve().parents[1] / "target/debug/lakelet"
        )
        with tempfile.TemporaryDirectory() as tmp:
            warehouse = Path(tmp).resolve() / "local warehouse"
            config = Path(tmp) / "config.yaml"

            def configure(location):
                config.write_text(
                    "catalog:\n"
                    "  lake:\n"
                    "    type: iceberg-hadoop\n"
                    f"    warehouse: {json.dumps(str(location))}\n"
                )

            def query(sql):
                result = subprocess.run(
                    [binary, "--config", config, "--command", sql],
                    capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr or result.stdout)
                return result.stdout

            configure(warehouse.as_uri())
            self.assertIn("ICEBERG-HADOOP", query("SHOW CATALOGS"))
            query("CREATE SCHEMA lake.sales")
            self.assertIn("sales", query("SHOW SCHEMAS FROM lake"))
            query("CREATE TABLE lake.sales.orders (id BIGINT NOT NULL, price DECIMAL(10, 2))")
            self.assertIn("orders", query("SHOW TABLES FROM lake.sales"))
            query("INSERT INTO lake.sales.orders VALUES (1, 12.50)")

            configure(warehouse)
            query("CREATE SCHEMA IF NOT EXISTS lake.sales")
            query("CREATE TABLE IF NOT EXISTS lake.sales.orders (id INT) USING ICEBERG")
            self.assertIn("12.50", query("SELECT price FROM lake.sales.orders"))
            query("INSERT INTO lake.sales.orders VALUES (2, 19.75)")
            meta = warehouse / "sales/orders/metadata"
            hint = meta / "version-hint.text"
            self.assertEqual("3", hint.read_text().strip())
            self.assertTrue((meta / "v3.metadata.json").is_file())
            self.assertIn("| 2 ", query("SELECT count(*) FROM lake.sales.`orders$snapshots`"))

            # A staging file must never be mistaken for the newest version.
            (meta / "v4.metadata.json.tmp").write_text("incomplete")
            for value in ("2", None, "invalid"):
                with self.subTest(hint=value):
                    if value is None:
                        hint.unlink()
                    else:
                        hint.write_text(value)
                    rows = query("SELECT price FROM lake.sales.orders ORDER BY id")
                    self.assertIn("12.50", rows)
                    self.assertIn("19.75", rows)
                    self.assertIn("2 row(s) fetched", rows)

            query("DROP TABLE lake.sales.orders")
            self.assertNotIn("orders", query("SHOW TABLES FROM lake.sales"))
            query("DROP SCHEMA lake.sales")
            self.assertNotIn("sales", query("SHOW SCHEMAS FROM lake"))


if __name__ == "__main__":
    unittest.main()
