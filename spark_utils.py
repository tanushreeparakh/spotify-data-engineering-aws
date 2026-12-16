
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, trim, lower, current_timestamp


def clean_column_names(df: DataFrame) -> DataFrame:
    """Convert column names to lowercase and replace spaces."""
    for old_name in df.columns:
        new_name = old_name.strip().lower().replace(" ", "_")
        df = df.withColumnRenamed(old_name, new_name)
    return df


def remove_duplicates(df: DataFrame, key_columns: list) -> DataFrame:
    """Remove duplicate records using key columns."""
    return df.dropDuplicates(key_columns)


def drop_empty_rows(df: DataFrame) -> DataFrame:
    """Remove rows where every column is null."""
    return df.dropna(how="all")


def add_processed_timestamp(df: DataFrame) -> DataFrame:
    """Add a timestamp showing when data was processed."""
    return df.withColumn("processed_at", current_timestamp())


def standardize_text(df: DataFrame, column_name: str) -> DataFrame:
    """Trim whitespace and convert text to lowercase."""
    return df.withColumn(
        column_name,
        lower(trim(col(column_name)))
    )
