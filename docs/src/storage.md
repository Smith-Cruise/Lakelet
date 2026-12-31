---
icon: lucide/hard-drive
---

# Storage

Configure object-store credentials and endpoints under the top-level `storage`
mapping. Each key is a unique storage name, and each entry specifies a `type`
and a non-empty `scopes` list of scheme or bucket scopes.

| Location scheme | Storage `type` |
| --- | --- |
| `s3://`, `s3a://` | `s3` |
| `oss://` | `oss` |
| `hdfs://` | None |

## Scope Matching

When Lakelet accesses an object-store location, it matches the location's
scheme and bucket against configured `scopes`, preferring a **bucket-level**
match over a **scheme-level** fallback:

- `scopes` is required, must be a list, and must contain at least one entry.
- Each scope must be either a **scheme root** (for example `s3://`, `s3a://`,
  or `oss://`) or a **bucket root** (for example `s3://my-bucket` or
  `s3://my-bucket/`). Sub-bucket path prefixes (such as
  `s3://my-bucket/warehouse/`) are rejected at startup.
- For `type: s3`, every entry in `scopes` must use the `s3://` or `s3a://`
  scheme. `s3://` and `s3a://` are treated equivalently, so `s3://my-bucket/`
  matches both `s3://my-bucket/...` and `s3a://my-bucket/...`.
- For `type: oss`, every entry in `scopes` must use the `oss://` scheme.
- Duplicate or equivalent scopes within or across storage entries (for example
  configuring both `s3://my-bucket` and `s3a://my-bucket`) are rejected at
  startup.
- Bucket matching is case-sensitive.
- When no configured scope matches a location, Lakelet falls back to the cloud
  provider's default credential chain (environment variables, shared profile,
  or instance metadata).

```yaml
storage:
  default_s3:
    type: s3
    region: "us-east-1"
    scopes:
      - "s3://"

  analytics_s3:
    type: s3
    region: "us-west-2"
    access-key: "analytics-ak"
    secret-key: "analytics-sk"
    scopes:
      - "s3://analytics-lake/"
```

## AWS S3 / S3-Compatible Storage <span id="aws-s3-s3-compatible-storge"></span>

Configure S3-compatible storage with `type: s3`.

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `type` | String | Yes | None | Must be `s3`. |
| `region` | String | No | `AWS_REGION` env | AWS region used for requests. Falls back to `AWS_REGION` / `AWS_DEFAULT_REGION` environment variables; errors if none is available. |
| `endpoint` | String | No | `AWS_ENDPOINT_URL` env | Custom endpoint for S3-compatible services such as MinIO. Falls back to `AWS_ENDPOINT_URL` / `AWS_ENDPOINT` / `AWS_S3_ENDPOINT` environment variables. Must not include the bucket name. |
| `access-key` | String | No | Credential chain | Access key. When unset, the environment/profile/instance metadata credential chain is used. |
| `secret-key` | String | No | Credential chain | Secret key. |
| `session-token` | String | No | None | Session token for temporary (STS) credentials. |
| `path-style-access` | Boolean | No | `false` | Uses path-style requests when `true`; otherwise uses virtual-hosted-style requests. |
| `scopes` | Array of Strings | Yes | None | Non-empty list of `s3://` or `s3a://` scheme or bucket scopes (no sub-bucket paths). |

```yaml
# MinIO / RustFS example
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
```

Self-hosted S3-compatible services (like MinIO or RustFS) usually set
`path-style-access: true`.

## Aliyun OSS

Configure Aliyun OSS with `type: oss`. Unlike S3, OSS has no environment
fallback for the endpoint, so a storage entry carrying at least `endpoint` is
always required; the keys themselves may still come from
`ALIBABA_CLOUD_ACCESS_KEY_ID` / `ALIBABA_CLOUD_ACCESS_KEY_SECRET` or an ECS RAM
role.

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `type` | String | Yes | None | Must be `oss`. |
| `endpoint` | String | Yes | None | OSS endpoint, for example `https://oss-cn-hangzhou.aliyuncs.com`. Must not include the bucket name. |
| `access-key` | String | No | None | Static access key ID. |
| `secret-key` | String | No | None | Static access key secret. |
| `path-style-access` | Boolean | No | `false` | Uses path-style requests when `true`; otherwise uses virtual-hosted-style requests. |
| `scopes` | Array of Strings | Yes | None | Non-empty list of `oss://` scheme or bucket scopes (no sub-bucket paths). |

```yaml
storage:
  hangzhou_oss:
    type: oss
    endpoint: "https://oss-cn-hangzhou.aliyuncs.com"
    access-key: "access-key"
    secret-key: "secret-key"
    scopes:
      - "oss://my-oss-bucket/"
```

## HDFS

HDFS requires no storage configuration.

Kerberos is not supported.
