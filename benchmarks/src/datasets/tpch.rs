use super::common;
use datafusion::error::DataFusionError;
use std::path::Path;

pub fn get_queries() -> Vec<String> {
    common::get_queries("testdata/tpch/queries")
}

pub fn get_query(id: &str) -> Result<String, DataFusionError> {
    common::get_query("testdata/tpch/queries", id)
}

/// Generates all TPC-H tables as parquet files in the specified data directory.
pub fn generate_tpch_data(_data_dir: &Path, _sf: f64, _parts: i32) {
    panic!(
        "TPC-H data generation is temporarily disabled during the DataFusion 51 downgrade because \
         tpchgen-arrow requires Arrow 58"
    );
}
