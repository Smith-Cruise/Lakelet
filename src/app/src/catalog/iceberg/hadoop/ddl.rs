use super::to_datafusion_error;
use crate::catalog::{CreateTableRequest, CreateTableSchema};
use datafusion::arrow::datatypes::{DataType as ArrowType, Field, Schema as ArrowSchema, TimeUnit};
use datafusion::common::{Result, not_impl_err, plan_datafusion_err, plan_err};
use datafusion::sql::planner::IdentNormalizer;
use iceberg::arrow::arrow_schema_to_schema_auto_assign_ids;
use iceberg::spec::Schema;
use sqlparser::ast::helpers::stmt_create_table::CreateTableBuilder;
use sqlparser::ast::{ColumnOption, DataType, ExactNumberInfo, HiveIOFormat, TimezoneInfo};

pub(super) fn build_schema(request: &CreateTableRequest<'_>) -> Result<Schema> {
    let stmt = request.definition;
    let supported = CreateTableBuilder::new(stmt.name.clone())
        .columns(stmt.columns.clone())
        .if_not_exists(stmt.if_not_exists)
        .hive_formats(stmt.hive_formats.clone())
        .build();
    if *stmt != supported
        || stmt.hive_formats.as_ref().is_some_and(|h| {
            h.row_format.is_some()
                || h.serde_properties.is_some()
                || h.location.is_some()
                || !matches!(h.storage, None | Some(HiveIOFormat::Using { .. }))
        })
    {
        return not_impl_err!(
            "Iceberg Hadoop CREATE TABLE supports unpartitioned tables with column definitions and optional USING ICEBERG"
        );
    }

    if let CreateTableSchema::Derived(schema) = &request.schema {
        return arrow_schema_to_schema_auto_assign_ids(schema).map_err(to_datafusion_error);
    }
    if stmt.columns.is_empty() {
        return plan_err!("CREATE TABLE requires at least one column");
    }
    let normalizer = IdentNormalizer::new(request.enable_ident_normalization);
    let mut fields = Vec::with_capacity(stmt.columns.len());
    for column in &stmt.columns {
        let name = normalizer.normalize(column.name.clone());
        let nullable = match column.options.as_slice() {
            [] => true,
            [opt] if opt.name.is_none() && opt.option == ColumnOption::Null => true,
            [opt] if opt.name.is_none() && opt.option == ColumnOption::NotNull => false,
            _ => return not_impl_err!("Unsupported Iceberg column options for {name}"),
        };
        fields.push(Field::new(name, field_type(&column.data_type)?, nullable));
    }
    arrow_schema_to_schema_auto_assign_ids(&ArrowSchema::new(fields))
        .map_err(|error| plan_datafusion_err!("{error}"))
}

fn field_type(ty: &DataType) -> Result<ArrowType> {
    use DataType as S;
    Ok(match ty {
        S::Boolean | S::Bool => ArrowType::Boolean,
        S::Int(None) | S::Integer(None) => ArrowType::Int32,
        S::BigInt(None) | S::Int64 => ArrowType::Int64,
        S::Float(ExactNumberInfo::None) | S::Real => ArrowType::Float32,
        S::Double(ExactNumberInfo::None) | S::DoublePrecision => ArrowType::Float64,
        S::String(None) | S::Varchar(None) | S::Text => ArrowType::Utf8,
        S::Date => ArrowType::Date32,
        S::Timestamp(None | Some(6), TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) => {
            ArrowType::Timestamp(TimeUnit::Microsecond, None)
        }
        S::Timestamp(None | Some(6), TimezoneInfo::WithTimeZone | TimezoneInfo::Tz) => {
            ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        }
        S::Binary(None) | S::Varbinary(None) => ArrowType::Binary,
        S::Decimal(info) | S::Numeric(info) | S::Dec(info) => {
            let (precision, scale) = match info {
                ExactNumberInfo::None => (10, 0),
                ExactNumberInfo::Precision(p) => (*p, 0),
                ExactNumberInfo::PrecisionAndScale(p, s) => (*p, *s),
            };
            if !(1..=38).contains(&precision) || scale < 0 || scale as u64 > precision {
                return plan_err!("Invalid Iceberg decimal type: {ty}");
            }
            ArrowType::Decimal128(precision as u8, scale as i8)
        }
        _ => return not_impl_err!("Unsupported Iceberg column type: {ty}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::table_format::TableFormat;
    use datafusion::common::ResolvedTableReference;
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;
    use std::sync::Arc;

    fn parse_create_table(sql: &str) -> sqlparser::ast::CreateTable {
        let mut stmts = Parser::parse_sql(&GenericDialect {}, sql).unwrap();
        match stmts.remove(0) {
            sqlparser::ast::Statement::CreateTable(ct) => ct,
            other => panic!("expected CREATE TABLE, got {other:?}"),
        }
    }

    fn build_from_sql(sql: &str) -> Result<Schema> {
        let ct = parse_create_table(sql);
        let request = CreateTableRequest {
            name: ResolvedTableReference {
                catalog: "lake".into(),
                schema: "sales".into(),
                table: "orders".into(),
            },
            table_format: TableFormat::Iceberg,
            definition: &ct,
            schema: CreateTableSchema::Declared,
            enable_ident_normalization: true,
        };
        build_schema(&request)
    }

    #[test]
    fn test_declared_sql_types_and_nullability() {
        let schema = build_from_sql(
            "CREATE TABLE lake.sales.orders (
                b BOOLEAN NOT NULL,
                i INT,
                l BIGINT NULL,
                f FLOAT,
                d DOUBLE,
                s VARCHAR,
                dt DATE,
                ts TIMESTAMP,
                tstz TIMESTAMPTZ,
                bin VARBINARY,
                dec DECIMAL(10, 2)
            )",
        )
        .unwrap();
        assert_eq!(schema.as_struct().fields().len(), 11);
        assert!(schema.field_by_name("b").unwrap().required);
        assert!(!schema.field_by_name("i").unwrap().required);
        assert!(!schema.field_by_name("l").unwrap().required);
    }

    #[test]
    fn test_derived_schema() {
        let ct = parse_create_table("CREATE TABLE lake.sales.orders");
        let arrow = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowType::Int64, false),
            Field::new("name", ArrowType::Utf8, true),
        ]));
        let request = CreateTableRequest {
            name: ResolvedTableReference {
                catalog: "lake".into(),
                schema: "sales".into(),
                table: "orders".into(),
            },
            table_format: TableFormat::Iceberg,
            definition: &ct,
            schema: CreateTableSchema::Derived(arrow),
            enable_ident_normalization: true,
        };
        let schema = build_schema(&request).unwrap();
        assert_eq!(schema.as_struct().fields().len(), 2);
    }

    #[test]
    fn test_invalid_ddl_rejected() {
        assert!(build_from_sql("CREATE TABLE lake.sales.orders (id INT, id BIGINT)").is_err());
        assert!(build_from_sql("CREATE TABLE lake.sales.orders (d DECIMAL(39, 2))").is_err());
        assert!(build_from_sql("CREATE TABLE lake.sales.orders (id INT PRIMARY KEY)").is_err());
        assert!(
            build_from_sql("CREATE TABLE lake.sales.orders (id INT) LOCATION '/tmp/x'").is_err()
        );
    }
}
