---
icon: lucide/database
---

# Iceberg REST

Use `type: iceberg-rest` under `catalog` to query existing Iceberg tables and
append rows with [`INSERT INTO`](../sql/insert.md).

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `type` | String | Yes | None | Must be `iceberg-rest`. |
| `uri` | String | Yes | None | HTTP(S) REST catalog base URL. |
| `warehouse` | String | No | None | Warehouse identifier. |
| `token` | String | No | None | Bearer token for authenticating requests to the REST service. |
| `vended-credentials` | Boolean | No | `true` | Uses credentials vended by the REST catalog first when `true`; set to `false` to ignore vended credentials and rely on top-level `storage` scope matching instead. |

For a service requiring bearer authentication:

```yaml
catalog:
  iceberg_prod:
    type: iceberg-rest
    uri: "https://catalog.example.com"
    warehouse: "warehouse_name"
    token: "<REST catalog access token>"
```

To ignore credentials supplied by the REST catalog and use a configured
[storage](../storage.md) entry instead (for example, when using a custom
endpoint), set `vended-credentials: false`:

```yaml
storage:
  prod_s3:
    type: s3
    region: "us-east-1"
    access-key: "<access key>"
    secret-key: "<secret key>"
    scopes:
      - "s3://prod-bucket/"

catalog:
  iceberg_prod:
    type: iceberg-rest
    uri: "https://catalog.example.com"
    warehouse: "warehouse_name"
    vended-credentials: false
```

## Storage Credentials

Lakelet resolves credentials per location in this order:

1. Credentials vended by the REST catalog in the table `config` response, when
   `vended-credentials` is `true` (the default) and the response includes
   credentials for the table. Prefix-scoped `storage-credentials` entries are
   not currently used.
2. Top-level [storage](../storage.md) entries matched by bucket or scheme in
   `scopes`.
3. The cloud provider's default credential chain (environment variables, shared
   profile, or instance metadata), when neither of the above applies.
