from pathlib import Path
import pandas as pd

BASE = Path("data-scraped/hot-100")
OUT = Path("data-process")
OUT.mkdir(parents=True, exist_ok=True)

def main():
    files = sorted(BASE.rglob("*.csv"))

    files = [f for f in files if len(f.stem) == 10 and f.stem[4] == "-" and f.stem[7] == "-"]

    chosen = {}
    for f in files:
        year_month = f.stem[:7]  # YYYY-MM
        if year_month not in chosen:
            chosen[year_month] = f

    selected_files = list(chosen.values())

    dfs = []
    for f in selected_files:
        df = pd.read_csv(f)

        df["chart_date"] = f.stem

        dfs.append(df)

    combined = pd.concat(dfs, ignore_index=True)

    wanted = ["chart_week", "chart_date", "current_week", "title", "performer", "last_week", "peak_pos", "wks_on_chart"]
    cols = [c for c in wanted if c in combined.columns] + [c for c in combined.columns if c not in wanted]
    combined = combined[cols]

    out_csv = OUT / "hot100_monthly_combined.csv"
    combined.to_csv(out_csv, index=False)

    (OUT / "hot100_monthly_selected_files.txt").write_text(
        "\n".join(str(p) for p in selected_files) + "\n"
    )

    print(f"Weekly files found: {len(files)}")
    print(f"Monthly files selected: {len(selected_files)}")
    print(f"Saved: {out_csv}")

if __name__ == "__main__":
    main()