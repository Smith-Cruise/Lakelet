---
icon: lucide/database
---

# TPC-H

Configure `type: tpch` under `catalog` to query read-only TPC-H tables. Lakelet
generates the data on demand.

## Configuration

```yaml
catalog:
  tpch:
    type: tpch
```

| Option | Type | Required | Description |
| --- | --- | --- | --- |
| `type` | String | Yes | Must be `tpch`. |

## Schemas

The schema name selects the scale factor.

| Schema | Scale factor |
| --- | --- |
| `sf1` | 1 |
| `sf10` | 10 |
| `sf100` | 100 |
| `sf300` | 300 |
| `sf1000` | 1000 |

## Tables

| Table |
| --- |
| `customer` |
| `lineitem` |
| `nation` |
| `orders` |
| `part` |
| `partsupp` |
| `region` |
| `supplier` |
