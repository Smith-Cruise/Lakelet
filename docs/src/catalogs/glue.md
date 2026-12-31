---
icon: lucide/cloud
---

# Glue

Use `type: glue` under `catalog` to connect to the AWS Glue Data Catalog.

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `type` | String | Yes | None | Must be `glue`. |
| `region` | String | No | AWS default | AWS region containing the Glue catalog. |
| `access-key` | String | No | AWS default credential chain | Static access key used for Glue API requests. |
| `secret-key` | String | No | AWS default credential chain | Static secret key used for Glue API requests. |
| `endpoint` | String | No | AWS default | Custom endpoint URL used for Glue API requests. |

```yaml
storage:
  prod_s3:
    type: s3
    region: "us-west-2"
    access-key: "access-key"
    secret-key: "secret-key"
    scopes:
      - "s3://prod-bucket/"

catalog:
  glue_prod:
    type: glue
    region: "us-west-2"
    access-key: "access-key"
    secret-key: "secret-key"
    endpoint: "http://127.0.0.1:4566"
```

Table data locations are authenticated via top-level [storage](../storage.md)
entries whose `scopes` match each location.
