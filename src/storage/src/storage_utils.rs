use crate::storage::{Storage, parse_location_schema_authority};
use datafusion::common::{DataFusionError, Result};
use opendal::options::DeleteOptions;

pub struct StorageUtils;

impl StorageUtils {
    pub async fn delete(storage: &Storage, location: &str, recursive: bool) -> Result<()> {
        let (scheme, authority) = parse_location_schema_authority(location)?;
        let operator = storage.build_operator(&scheme, &authority)?;
        let prefix = format!("{scheme}://{authority}/");
        let path = location.strip_prefix(&prefix).unwrap_or("");
        let options = DeleteOptions {
            recursive,
            ..Default::default()
        };
        operator
            .delete_options(path, options)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }
}
