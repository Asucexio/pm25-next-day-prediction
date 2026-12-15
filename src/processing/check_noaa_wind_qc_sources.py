
from pathlib import Path
import pandas as pd

DATA_DIR = Path("data/raw/noaa")

for file in sorted(DATA_DIR.glob("GHCNh_USW00023050_*.psv")):
    print("\n" + "=" * 55)
    print(file.name)

    columns = [
        "DATE",
        "wind_speed",
        "wind_speed_Quality_Code",
        "wind_speed_Source_Code",
    ]

    df = pd.read_csv(
        file,
        sep="|",
        usecols=columns,
        dtype={
            "wind_speed_Quality_Code": "string",
            "wind_speed_Source_Code": "string",
        },
        low_memory=False,
    )

    print("\nQuality code + source code counts:")

    summary = (
        df.groupby(
            ["wind_speed_Source_Code", "wind_speed_Quality_Code"],
            dropna=False
        )
        .size()
        .reset_index(name="records")
        .sort_values("records", ascending=False)
    )

    print(summary.to_string(index=False))

print("\nWind quality/source inspection completed!")
