import pandas as pd
import pyarrow.parquet as pq

# File path
parquet_file = 'data/yellow_tripdata_2024-01.parquet'

print("=" * 60)
print("Testing Parquet File Processing")
print("=" * 60)

try:
    # Method 1: Read with pandas
    print("\n1. Reading with pandas...")
    df = pd.read_parquet(parquet_file)
    
    print(f"   ✓ Successfully loaded!")
    print(f"   Rows: {len(df):,}")
    print(f"   Columns: {len(df.columns)}")
    
    print("\n2. Column names:")
    for i, col in enumerate(df.columns, 1):
        print(f"   {i}. {col}")
    
    print("\n3. First few rows:")
    print(df.head(3))
    
    print("\n4. Data types:")
    print(df.dtypes)
    
    print("\n5. Basic statistics:")
    print(df.describe())
    
    # Method 2: Read with pyarrow (more memory efficient for large files)
    print("\n6. Reading metadata with pyarrow...")
    parquet_file_obj = pq.ParquetFile(parquet_file)
    print(f"   Number of row groups: {parquet_file_obj.num_row_groups}")
    print(f"   Schema: {parquet_file_obj.schema}")
    
    print("\n" + "=" * 60)
    print("✓ ALL TESTS PASSED - Ready to process parquet files!")
    print("=" * 60)

except Exception as e:
    print(f"\n✗ ERROR: {e}")
    print("\nPlease check:")
    print("1. pandas is installed: pip install pandas")
    print("2. pyarrow is installed: pip install pyarrow")
    print("3. File downloaded correctly")

