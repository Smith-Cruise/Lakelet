---
icon: lucide/database
---

# TPC-DS

Configure `type: tpcds` under `catalog` to query read-only TPC-DS tables. Lakelet
generates the data on demand.

## Configuration

```yaml
catalog:
  tpcds:
    type: tpcds
```

| Option | Type | Required | Description |
| --- | --- | --- | --- |
| `type` | String | Yes | Must be `tpcds`. |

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
| `call_center` |
| `catalog_page` |
| `catalog_returns` |
| `catalog_sales` |
| `customer` |
| `customer_address` |
| `customer_demographics` |
| `date_dim` |
| `household_demographics` |
| `income_band` |
| `inventory` |
| `item` |
| `promotion` |
| `reason` |
| `ship_mode` |
| `store` |
| `store_returns` |
| `store_sales` |
| `time_dim` |
| `warehouse` |
| `web_page` |
| `web_returns` |
| `web_sales` |
| `web_site` |
