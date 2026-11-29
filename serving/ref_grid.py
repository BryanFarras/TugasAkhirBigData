"""Tabel dimensi grid -> provinsi, dimuat sekali ke memori."""
from functools import lru_cache

import pandas as pd

from serving import config


@lru_cache(maxsize=1)
def ref_frame() -> pd.DataFrame:
    return pd.read_csv(config.REF_GRID_PATH)


@lru_cache(maxsize=1)
def ref_lookup() -> dict[str, dict]:
    return ref_frame().set_index("grid_id").to_dict(orient="index")
