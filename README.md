# Lakelet

[![codecov](https://codecov.io/gh/Smith-Cruise/Lakelet/graph/badge.svg)](https://codecov.io/gh/Smith-Cruise/Lakelet)

Lakelet queries lakehouse tables with SQL. It runs as a single binary without a
Spark cluster.

```sql
show catalogs;
use catalog hms;
select * from default.orders limit 10;
```

## Features

| Area | Support |
| --- | --- |
| Catalog | Hive Metastore, AWS Glue, Iceberg Hadoop, Paimon filesystem, Iceberg REST |
| Table format | Iceberg, Hive, Paimon, Delta Lake |
| File format | Parquet, Hive TextFile |
| Storage | S3 / S3-compatible storage, Aliyun OSS, HDFS |

## Quick Start

Install the latest nightly binary into the current directory (Linux and macOS;
Windows builds are on the [releases page](https://github.com/Smith-Cruise/Lakelet/releases)):

```bash
curl -fsSL https://lakelet.dev/install.sh | sh
```

Or build from source, more details see the [docs](https://lakelet.dev/getting-started/#build-from-source):

```bash
cargo build --release
cp target/release/lakelet .
cp config_demo.yaml config.yaml
```

Configure at least one external catalog in
`config.yaml`:

```yaml
storage:
  local_minio:
    type: s3
    region: "us-east-1"
    endpoint: "http://127.0.0.1:9000"
    access-key: "admin"
    secret-key: "password"
    path-style-access: true
    scopes:
      - "s3://bucket/"

catalog:
  hms:
    type: hms
    metastore-uri: "127.0.0.1:9083"
```

Start the SQL shell:

```bash
./lakelet --config config.yaml
```

Run one SQL command and exit:

```bash
./lakelet --config config.yaml --command "show catalogs;"
```

Run SQL from a file:

```bash
./lakelet --config config.yaml --file query.sql
```

Start the server:

```bash
./lakelet --config config.yaml --server
```

## Basic SQL

```sql
show catalogs;
use catalog hms;
show schemas;
use default;
show tables;
select * from my_table limit 10;
```

You can also use fully qualified table names:

```sql
select * from hms.default.my_table limit 10;
```

## Documentation

https://lakelet.dev/
