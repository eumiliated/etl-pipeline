import polars as pl
from pathlib import Path

raw_dir = Path("../data/raw")
for f in raw_dir.glob("*.csv"):
    print(f"\n{'='*60}")
    print(f"FILE: {f.name}")
    print(f"SIZE: {f.stat().st_size / 1e6:.1f} MB")
    
    lf = pl.scan_csv(f)
    print(f"SCHEMA: {lf.schema}")
    print(f"ROW COUNT (approx): {lf.select(pl.len()).collect().item():,}")
    print(f"HEAD:\n{lf.head(3).collect()}")
    print(f"NULL COUNTS:\n{lf.select(pl.all().null_count()).collect()}")