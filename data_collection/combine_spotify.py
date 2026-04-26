import pandas as pd
from pathlib import Path

base_path = Path("Spotify")

dfs = []

for file in base_path.rglob("*.csv"):
    df = pd.read_csv(file)

    date = "-".join(file.stem.split("-")[-3:])
    df["date"] = pd.to_datetime(date)

    dfs.append(df)

final_df = pd.concat(dfs, ignore_index=True)

final_df = final_df.sort_values(by=["date", "rank"], ascending=[True, True])

final_df.to_csv("streaming_data.csv", index=False)