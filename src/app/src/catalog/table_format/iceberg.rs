use crate::catalog::table_format::iceberg::iceberg_file_io::IcebergStorageFactory;
use crate::table_format::iceberg::iceberg_table_provider::IcebergTableProvider;
use crate::table_format::metadata_table::MetadataTableType;
use datafusion::catalog::TableProvider;
use datafusion::common::ResolvedTableReference;
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use iceberg::inspect::MetadataTableType as IcebergMetadataTableType;
use iceberg::io::{FileIO, FileIOBuilder};
use iceberg::table::StaticTable;
use iceberg::{NamespaceIdent, TableIdent};
use iceberg_datafusion::metadata::IcebergMetadataTableProvider;
use lakelet_storage::storage::StorageManager;
use std::sync::Arc;

pub(crate) mod iceberg_file_io;
pub(crate) mod iceberg_table_provider;

impl TryFrom<MetadataTableType> for IcebergMetadataTableType {
    type Error = DataFusionError;

    fn try_from(metadata_type: MetadataTableType) -> Result<Self> {
        match metadata_type {
            MetadataTableType::Snapshots => Ok(Self::Snapshots),
            MetadataTableType::Manifests => Ok(Self::Manifests),
            MetadataTableType::History => Ok(Self::History),
            _ => Err(DataFusionError::NotImplemented(format!(
                "iceberg metadata table {metadata_type:?} is not supported"
            ))),
        }
    }
}

pub struct IcebergTableProviderFactory {}

impl IcebergTableProviderFactory {
    pub async fn try_create_table_provider(
        table_reference: ResolvedTableReference,
        table_location: String,
        metadata_location: String,
        metadata_table_type: Option<MetadataTableType>,
        storage_manager: Arc<StorageManager>,
    ) -> Result<Arc<dyn TableProvider>> {
        let file_io = build_file_io(&metadata_location, &storage_manager)?;

        let iceberg_identifier: TableIdent = TableIdent {
            namespace: NamespaceIdent::new(table_reference.schema.to_string()),
            name: table_reference.table.to_string(),
        };

        let iceberg_table =
            StaticTable::from_metadata_file(&metadata_location, iceberg_identifier, file_io)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?
                .into_table();

        if let Some(metadata_table_type) = metadata_table_type {
            Ok(Arc::new(IcebergMetadataTableProvider::new(
                iceberg_table,
                metadata_table_type.try_into()?,
            )))
        } else {
            let iceberg_table = IcebergTableProvider::try_new_from_table(
                table_reference,
                table_location,
                iceberg_table,
            )
            .await?;
            Ok(Arc::new(iceberg_table))
        }
    }
}

fn build_file_io(metadata_location: &str, storage_manager: &Arc<StorageManager>) -> Result<FileIO> {
    // Validate the scheme and backend config up front so table loading fails
    // with a clear error instead of on the first lazy file access; the built
    // operator is cached in `storage_manager` for subsequent reuse.
    storage_manager.get_operator_for_location(metadata_location)?;

    Ok(FileIOBuilder::new(Arc::new(IcebergStorageFactory::new(
        Arc::clone(storage_manager),
        false,
    )))
    .build())
}
