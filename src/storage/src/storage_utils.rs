use crate::storage::{Storage, parse_location_schema_authority};
use datafusion::common::{DataFusionError, Result};
use opendal::options::DeleteOptions;
use url::Url;

pub struct StorageUtils;

impl StorageUtils {
    pub async fn delete(storage: &Storage, location: &str, recursive: bool) -> Result<()> {
        let (scheme, authority) = parse_location_schema_authority(location)?;
        let operator = storage.build_operator(&scheme, &authority)?;
        let path = Self::parse_object_path(location)?;
        let options = DeleteOptions {
            recursive,
            ..Default::default()
        };
        operator
            .delete_options(&path, options)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    fn parse_object_path(location: &str) -> Result<String> {
        let parsed_url =
            Url::parse(location).map_err(|e| DataFusionError::External(Box::new(e)))?;
        let path = parsed_url.path().trim_start_matches('/');
        if path.is_empty() {
            return Err(DataFusionError::Execution(format!(
                "Invalid storage path: {location}"
            )));
        }
        Ok(path.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_object_path() {
        assert_eq!(
            StorageUtils::parse_object_path("S3://bucket/orders/").unwrap(),
            "orders/"
        );
        assert_eq!(
            StorageUtils::parse_object_path("s3://bucket/path/table%2Fname/").unwrap(),
            "path/table%2Fname/"
        );
        assert!(StorageUtils::parse_object_path("s3://bucket").is_err());
        assert!(StorageUtils::parse_object_path("s3://bucket/").is_err());
    }
}
