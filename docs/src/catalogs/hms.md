---
icon: lucide/warehouse
---

# HMS

Use `type: hms` under `catalog` to connect to a Hive Metastore through Thrift.

| Option | Type | Required | Description |
| --- | --- | --- | --- |
| `type` | String | Yes | Must be `hms`. |
| `metastore-uri` | String | Yes | Hive Metastore address in `host:port` form. |

```yaml
storage:
  prod_s3:
    type: s3
    region: "us-east-1"
    access-key: "access-key"
    secret-key: "secret-key"
    scopes:
      - "s3://prod-bucket/"

catalog:
  hms_prod:
    type: hms
    metastore-uri: "hms.example.com:9083"
```

The metastore URI must not include a URI scheme `thrift://`.

Table data locations are authenticated via top-level [storage](../storage.md)
entries whose `scopes` match each location.
