class DataSourceUnavailable(Exception):
    """Sumber data (HBase atau Parquet lake) belum bisa dibaca; dibalas HTTP 503."""
