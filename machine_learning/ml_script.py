import pandas as pd
import numpy as np
import re

from sklearn.model_selection import train_test_split
from sklearn.compose import ColumnTransformer
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.ensemble import RandomForestClassifier

def normalize_artist(name):
    if pd.isna(name):
        return np.nan

    name = str(name).lower().strip()
    name = re.sub(r"[^\w\s]", "", name)
    name = re.sub(r"\s+", " ", name).strip()

    if name == "":
        return np.nan

    return name

def weighted_avg(df, value_col, weight_col):
    valid = df[[value_col, weight_col]].dropna()
    if len(valid) == 0:
        return np.nan
    return np.average(valid[value_col], weights=valid[weight_col])

def main():
    spotify = pd.read_parquet("gs://msba405-group4-data/processed/spotify_processed")
    billboard = pd.read_parquet("gs://msba405-group4-data/processed/billboard_data/artist_first_appearance")
    musicbrainz = pd.read_parquet("gs://msba405-group4-data/processed/musicbrainz_data/artists_model")
    census = pd.read_parquet("gs://msba405-group4-data/processed/census_data/census_long")
    artists = pd.read_parquet("gs://msba405-group4-data/processed/musicbrainz_data/artists_clean")

    spotify["artist_norm"] = spotify["artist"].apply(normalize_artist)
    billboard["artist_norm"] = billboard["artist"].apply(normalize_artist)
    musicbrainz["artist_norm"] = musicbrainz["artist_name_clean"].apply(normalize_artist)

    spotify["date"] = pd.to_datetime(spotify["date"])
    billboard["first_hot100_week"] = pd.to_datetime(billboard["first_hot100_week"])

    spotify["year"] = spotify["date"].dt.year
    billboard["breakout_year"] = billboard["first_hot100_week"].dt.year

    label_map = {
        "Total population": "total_population",
        "Median age (years)": "median_age_years",
        "Under 18 years": "pct_under_18",
        "65 years and over": "pct_over_65",
        "Hispanic or Latino (of any race)": "pct_hispanic_latino",
        "Total housing units": "total_housing_units"
    }

    census_subset = census[census["label"].isin(label_map.keys())].copy()

    census_subset["feature_value"] = np.where(
        census_subset["label"].isin([
            "Total population",
            "Median age (years)",
            "Total housing units"
        ]),
        census_subset["estimate"],
        census_subset["percent"]
    )

    census_state_features = census_subset.pivot_table(
        index=["year", "state"],
        columns="label",
        values="feature_value",
        aggfunc="first"
    ).reset_index()

    census_state_features = census_state_features.rename(columns=label_map)

    required_cols = [
        "total_population",
        "median_age_years",
        "pct_under_18",
        "pct_over_65",
        "pct_hispanic_latino",
        "total_housing_units"
    ]

    for col in required_cols:
        if col not in census_state_features.columns:
            census_state_features[col] = np.nan

    us_totals = census_state_features.groupby("year", as_index=False).agg({
        "total_population": "sum",
        "total_housing_units": "sum"
    })

    us_weighted = census_state_features.groupby("year").apply(
        lambda x: pd.Series({
            "us_median_age_years": weighted_avg(x, "median_age_years", "total_population"),
            "us_pct_under_18": weighted_avg(x, "pct_under_18", "total_population"),
            "us_pct_over_65": weighted_avg(x, "pct_over_65", "total_population"),
            "us_pct_hispanic_latino": weighted_avg(x, "pct_hispanic_latino", "total_population")
        })
    ).reset_index()

    us_census = us_totals.merge(us_weighted, on="year", how="left")

    spotify_artist = (
        spotify
        .groupby("artist_norm", as_index=False)
        .agg(
            first_spotify_week=("date", "min"),
            avg_total_streams=("total_streams", "mean"),
            max_total_streams=("total_streams", "max"),
            avg_stream_growth=("stream_growth", "mean"),
            max_stream_growth=("stream_growth", "max"),
            avg_rolling_4week_streams=("rolling_4week_streams", "mean"),
            avg_track_count=("track_count", "mean"),
            avg_rank=("avg_rank", "mean"),
            spotify_observations=("date", "count"),
            first_year=("year", "min")
        )
    )

    billboard["breakout"] = 1

    billboard_label = billboard[[
        "artist_norm",
        "first_hot100_week",
        "total_chart_entries",
        "best_chart_rank",
        "breakout"
    ]].copy()

    model_df = spotify_artist.merge(
        billboard_label,
        on="artist_norm",
        how="left"
    )

    model_df["breakout"] = model_df["breakout"].fillna(0).astype(int)

    musicbrainz_small = musicbrainz[[
        "artist_norm",
        "artist_type",
        "country_code",
        "area_name",
        "start_year",
        "is_active",
        "num_release_groups",
        "first_release_year",
        "latest_release_year",
        "album_count",
        "single_count",
        "ep_count"
    ]].copy()

    model_df = model_df.merge(
        musicbrainz_small,
        on="artist_norm",
        how="left"
    )

    model_df = model_df.merge(
        us_census,
        left_on="first_year",
        right_on="year",
        how="left"
    )

    current_year = 2026

    model_df["career_length"] = np.where(
        model_df["start_year"].notna(),
        current_year - model_df["start_year"],
        np.nan
    )

    model_df["has_billboard_history"] = np.where(
        model_df["first_hot100_week"].notna(),
        1,
        0
    )

    feature_cols_num = [
        "avg_total_streams",
        "max_total_streams",
        "avg_stream_growth",
        "max_stream_growth",
        "avg_rolling_4week_streams",
        "avg_track_count",
        "avg_rank",
        "spotify_observations",
        "start_year",
        "is_active",
        "num_release_groups",
        "first_release_year",
        "latest_release_year",
        "album_count",
        "single_count",
        "ep_count",
        "career_length",
        "total_population",
        "total_housing_units",
        "us_median_age_years",
        "us_pct_under_18",
        "us_pct_over_65",
        "us_pct_hispanic_latino"
    ]

    feature_cols_cat = [
        "artist_type",
        "country_code",
        "area_name"
    ]

    X = model_df[feature_cols_num + feature_cols_cat].copy()
    X["artist_norm"] = model_df["artist_norm"]
    y = model_df["breakout"].copy()

    X_train, X_test, y_train, y_test = train_test_split(
        X,
        y,
        test_size=0.2,
        random_state=42,
        stratify=y
    )

    numeric_transformer = Pipeline(steps=[
        ("imputer", SimpleImputer(strategy="median")),
        ("scaler", StandardScaler())
    ])

    categorical_transformer = Pipeline(steps=[
        ("imputer", SimpleImputer(strategy="most_frequent")),
        ("onehot", OneHotEncoder(handle_unknown="ignore"))
    ])

    preprocessor = ColumnTransformer(
        transformers=[
            ("num", numeric_transformer, feature_cols_num),
            ("cat", categorical_transformer, feature_cols_cat)
        ]
    )

    logit_model = Pipeline(steps=[
        ("preprocessor", preprocessor),
        ("classifier", LogisticRegression(max_iter=2000))
    ])

    logit_model.fit(X_train, y_train)

    logit_preds = logit_model.predict(X_test)
    logit_probs = logit_model.predict_proba(X_test)[:, 1]

    rf_model = Pipeline(steps=[
        ("preprocessor", preprocessor),
        ("classifier", RandomForestClassifier(
            n_estimators=300,
            random_state=42,
            max_depth=8,
            min_samples_leaf=5
        ))
    ])

    rf_model.fit(X_train, y_train)
    rf_preds = rf_model.predict(X_test)
    rf_probs = rf_model.predict_proba(X_test)[:, 1]

    full_probs = rf_model.predict_proba(X)[:,1]

    artist_results = X[["artist_norm"]].reset_index(drop=True).copy()
    artist_results["breakout_probability"] = full_probs

    artist_results = artist_results.dropna(subset=["artist_norm"])

    artists_small = artists[[
        "artist_name_clean",
        "country_code",
        "area_name_raw"
    ]].copy()

    artists_small = artists_small.sort_values(
        by="country_code",
        ascending=False,
        na_position="last"
    )

    artists_small = artists_small.drop_duplicates(
        subset="artist_name_clean"
    )

    artists_small = artists_small.rename(columns={
        "artist_name_clean": "artist_norm",
        "area_name_raw": "country_name"
    })

    final = artist_results.merge(
        artists_small,
        on="artist_norm",
        how="left"
    )

    artist_results.to_csv(
        "gs://msba405-group4-data/models/artist_breakout_predictions.csv",
        index=False
    )

    final.to_csv(
        "gs://msba405-group4-data/models/artist_predictions_enriched.csv",
        index=False
    )

if __name__ == "__main__":
    main()