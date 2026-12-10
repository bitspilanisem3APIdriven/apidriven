"""Solar power data pipeline (Prefect).

Run once with ``python pipeline.py`` or serve locally with
``python pipeline.py --serve``. For Cloud-managed runs, deploy
``pipeline.py:solar_pipeline`` from the source repository.
"""
import os
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns
from prefect import flow, get_run_logger, task
from sklearn.ensemble import RandomForestRegressor
from sklearn.preprocessing import MinMaxScaler

PROJECT_DIR = Path(__file__).resolve().parent
DATA_DIR = PROJECT_DIR / "data"
PLOTS = PROJECT_DIR / "output" / "plots"


@task(name="data-ingestion")
def ingest():
    log = get_run_logger()
    gen1 = pd.read_csv(DATA_DIR / "Plant_1_Generation_Data.csv")
    gen2 = pd.read_csv(DATA_DIR / "Plant_2_Generation_Data.csv")
    weather1 = pd.read_csv(DATA_DIR / "Plant_1_Weather_Sensor_Data.csv")
    weather2 = pd.read_csv(DATA_DIR / "Plant_2_Weather_Sensor_Data.csv")

    # plant 1 dates are day-first, the other files are year-first
    gen1["DATE_TIME"] = pd.to_datetime(gen1["DATE_TIME"], format="%d-%m-%Y %H:%M")
    gen2["DATE_TIME"] = pd.to_datetime(gen2["DATE_TIME"])
    weather1["DATE_TIME"] = pd.to_datetime(weather1["DATE_TIME"])
    weather2["DATE_TIME"] = pd.to_datetime(weather2["DATE_TIME"])

    generation = pd.concat([gen1, gen2])
    weather = pd.concat([weather1, weather2]).drop(columns=["SOURCE_KEY"])
    df = generation.merge(weather, on=["DATE_TIME", "PLANT_ID"], how="left")
    log.info("Loaded %d rows and %d columns", df.shape[0], df.shape[1])
    return df


@task(name="data-preprocessing")
def preprocess(df):
    log = get_run_logger()
    log.info("Data types:\n%s", df.dtypes)
    log.info("Summary statistics:\n%s", df.describe())
    log.info("Missing values before:\n%s", df.isnull().sum())

    for col in ["AMBIENT_TEMPERATURE", "MODULE_TEMPERATURE", "IRRADIATION"]:
        df[col] = df[col].fillna(df[col].median())
    log.info("Missing values after:\n%s", df.isnull().sum())

    num_cols = ["DC_POWER", "AC_POWER", "DAILY_YIELD", "TOTAL_YIELD",
                "AMBIENT_TEMPERATURE", "MODULE_TEMPERATURE", "IRRADIATION"]
    df_norm = df.copy()
    df_norm[num_cols] = MinMaxScaler().fit_transform(df[num_cols])
    log.info("Normalized data (min/max):\n%s", df_norm[num_cols].describe().loc[["min", "max"]])
    return df_norm


@task(name="exploratory-data-analysis")
def eda(df):
    log = get_run_logger()
    df["HOUR"] = df["DATE_TIME"].dt.hour
    df["PLANT_CODE"] = df["PLANT_ID"].map({4135001: 0, 4136001: 1})
    df["PLANT"] = df["PLANT_ID"].map({4135001: "Plant 1", 4136001: "Plant 2"})
    df["IRRADIATION_BIN"] = pd.cut(df["IRRADIATION"], bins=[-0.01, 0.01, 0.3, 0.6, 1.5],
                                   labels=["None", "Low", "Medium", "High"])
    log.info("Average AC power by irradiation bin:\n%s",
             df.groupby("IRRADIATION_BIN", observed=True)["AC_POWER"].mean())
    log.info("Average AC power by plant:\n%s", df.groupby("PLANT")["AC_POWER"].mean())
    df["IRRADIATION_BIN_CODE"] = df["IRRADIATION_BIN"].cat.codes

    cols = ["DC_POWER", "AC_POWER", "DAILY_YIELD", "AMBIENT_TEMPERATURE", "MODULE_TEMPERATURE", "IRRADIATION"]
    corr = df[cols].corr()
    log.info("Correlation:\n%s", corr.round(2))
    log.info("Categorical vs numeric correlation:\n%s",
             df[["PLANT_CODE", "IRRADIATION_BIN_CODE", "AC_POWER"]].corr().round(2))
    log.info("Categorical vs categorical:\n%s", pd.crosstab(df["PLANT"], df["IRRADIATION_BIN"]))

    plt.figure(figsize=(7, 5))
    sns.heatmap(corr, annot=True, cmap="coolwarm")
    plt.savefig(PLOTS / "correlation_heatmap.png")
    plt.close()

    sns.histplot(df["AC_POWER"], bins=40)
    plt.savefig(PLOTS / "ac_power_distribution.png")
    plt.close()

    sns.histplot(df["IRRADIATION"], bins=40)
    plt.savefig(PLOTS / "irradiation_distribution.png")
    plt.close()

    sns.boxplot(data=df, x="PLANT", y="AC_POWER")
    plt.savefig(PLOTS / "ac_power_by_plant.png")
    plt.close()

    sample = df.sample(5000, random_state=1)
    sns.scatterplot(data=sample, x="IRRADIATION", y="DC_POWER", hue="PLANT", s=10)
    plt.savefig(PLOTS / "irradiation_vs_dc_power.png")
    plt.close()

    sns.lineplot(data=df, x="HOUR", y="AC_POWER", hue="PLANT")
    plt.savefig(PLOTS / "ac_power_by_hour.png")
    plt.close()
    log.info("Charts saved in %s", PLOTS)
    return df


@task(name="feature-importance")
def feature_importance(df):
    log = get_run_logger()
    features = ["AMBIENT_TEMPERATURE", "MODULE_TEMPERATURE", "IRRADIATION", "HOUR", "PLANT_CODE"]
    sample = df.sample(20000, random_state=1)
    model = RandomForestRegressor(n_estimators=50, max_depth=10, random_state=1)
    model.fit(sample[features], sample["AC_POWER"])
    importance = pd.Series(model.feature_importances_, index=features).sort_values(ascending=False)
    log.info("Feature importance:\n%s", importance)

    importance.sort_values().plot(kind="barh")
    plt.tight_layout()
    plt.savefig(PLOTS / "feature_importance.png")
    plt.close()
    return importance


@flow(name="solar-power-pipeline")
def solar_pipeline():
    log = get_run_logger()
    PLOTS.mkdir(parents=True, exist_ok=True)
    log.info("Pipeline started")
    df = ingest()
    df = preprocess(df)
    df = eda(df)
    importance = feature_importance(df)
    log.info("Pipeline finished. Top feature: %s", importance.index[0])


if __name__ == "__main__":
    os.makedirs(PLOTS, exist_ok=True)
    if "--serve" in sys.argv:
        solar_pipeline.serve(name="solar-pipeline-every-2-min", interval=120)
    else:
        solar_pipeline()