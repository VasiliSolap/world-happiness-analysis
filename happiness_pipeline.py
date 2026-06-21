"""
World Happiness Analysis Pipeline
Author: Vasili Solap

An end-to-end data pipeline that loads, analyzes, and visualizes
World Happiness Report data from 2015 to 2024.
Orchestrated with Prefect.
"""

import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
from scipy import stats
from prefect import task, flow
from prefect.logging import get_run_logger
import os

# Directory paths
DATA_DIR = "resources/happiness_project"
OUTPUT_DIR = "outputs"


# ---------- LOAD ----------

@task(retries=3, retry_delay_seconds=2)
def load_data():
    """Load all 10 yearly CSV files and merge into one DataFrame."""
    logger = get_run_logger()
    all_data = []

    for year in range(2015, 2025):
        file_path = f"{DATA_DIR}/world_happiness_{year}.csv"
        df = pd.read_csv(file_path, sep=";", decimal=",")

        # 2024 file uses "Ladder score" instead of "Happiness score" — normalize
        if "Ladder score" in df.columns:
            df = df.rename(columns={"Ladder score": "Happiness score"})

        df["year"] = year
        all_data.append(df)
        logger.info(f"Loaded year: {year}")

    merged = pd.concat(all_data, ignore_index=True)
    merged.to_csv(f"{OUTPUT_DIR}/merged_happiness.csv", index=False)
    logger.info(f"Total rows: {len(merged)}")
    return merged


# ---------- DESCRIPTIVE STATS ----------

@task
def descriptive_stats(df):
    """Compute descriptive statistics for happiness scores by year and region."""
    logger = get_run_logger()

    mean = df["Happiness score"].mean()
    median = df["Happiness score"].median()
    std = df["Happiness score"].std()

    logger.info(f"Mean happiness:   {mean:.3f}")
    logger.info(f"Median happiness: {median:.3f}")
    logger.info(f"STD happiness:    {std:.3f}")

    by_year = df.groupby("year")["Happiness score"].mean()
    logger.info(f"By year:\n{by_year}")

    by_region = df.groupby("Regional indicator")["Happiness score"].mean()
    logger.info(f"By region:\n{by_region}")

    return df


# ---------- VISUALIZATIONS ----------

@task
def visualizations(df):
    """Create and save four visualizations: histogram, boxplot, scatter, heatmap."""
    logger = get_run_logger()
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    # Histogram
    plt.hist(df["Happiness score"].dropna(), bins=20)
    plt.title("Happiness Score Distribution")
    plt.xlabel("Happiness Score")
    plt.ylabel("Frequency")
    plt.savefig(f"{OUTPUT_DIR}/happiness_histogram.png")
    plt.close()
    logger.info("Saved happiness_histogram.png")

    # Boxplot by year
    data_by_year = [df[df["year"] == year]["Happiness score"].dropna().values
                    for year in sorted(df["year"].unique())]
    years = sorted(df["year"].unique())
    plt.boxplot(data_by_year, tick_labels=years)
    plt.title("Happiness Score by Year")
    plt.xlabel("Year")
    plt.ylabel("Happiness Score")
    plt.savefig(f"{OUTPUT_DIR}/happiness_by_year.png")
    plt.close()
    logger.info("Saved happiness_by_year.png")

    # GDP vs Happiness scatter
    plt.scatter(df["GDP per capita"], df["Happiness score"], alpha=0.5)
    plt.title("GDP per Capita vs Happiness Score")
    plt.xlabel("GDP per Capita")
    plt.ylabel("Happiness Score")
    plt.savefig(f"{OUTPUT_DIR}/gdp_vs_happiness.png")
    plt.close()
    logger.info("Saved gdp_vs_happiness.png")

    # Correlation heatmap
    numeric_cols = [
        "Happiness score", "GDP per capita", "Social support",
        "Healthy life expectancy", "Freedom to make life choices",
        "Generosity", "Perceptions of corruption"
    ]
    corr = df[numeric_cols].corr()
    sns.heatmap(corr, annot=True, fmt=".2f")
    plt.title("Correlation Heatmap")
    plt.tight_layout()
    plt.savefig(f"{OUTPUT_DIR}/correlation_heatmap.png")
    plt.close()
    logger.info("Saved correlation_heatmap.png")

    return df


# ---------- HYPOTHESIS TESTING ----------

@task
def hypothesis_testing(df):
    """
    Two t-tests:
    1. Pre-pandemic (2019) vs pandemic year (2020)
    2. Western Europe vs Sub-Saharan Africa
    """
    logger = get_run_logger()

    # Test 1: 2019 vs 2020
    group_2019 = df[df["year"] == 2019]["Happiness score"].dropna()
    group_2020 = df[df["year"] == 2020]["Happiness score"].dropna()
    t_stat, p_value = stats.ttest_ind(group_2019, group_2020)

    logger.info(f"2019 mean: {group_2019.mean():.3f}")
    logger.info(f"2020 mean: {group_2020.mean():.3f}")
    logger.info(f"T-statistic: {t_stat:.3f} | P-value: {p_value:.4f}")
    logger.info("Result: Significant difference — pandemic likely affected happiness"
                if p_value < 0.05 else "Result: No significant difference found")

    # Test 2: Western Europe vs Sub-Saharan Africa
    europe = df[df["Regional indicator"] == "Western Europe"]["Happiness score"].dropna()
    africa = df[df["Regional indicator"] == "Sub-Saharan Africa"]["Happiness score"].dropna()
    t_stat2, p_value2 = stats.ttest_ind(europe, africa)

    logger.info(f"Western Europe mean:    {europe.mean():.3f}")
    logger.info(f"Sub-Saharan Africa mean:{africa.mean():.3f}")
    logger.info(f"T-statistic: {t_stat2:.3f} | P-value: {p_value2:.4f}")
    logger.info("Result: Western Europe significantly happier than Sub-Saharan Africa"
                if p_value2 < 0.05 else "Result: No significant difference found")

    return df, p_value


# ---------- CORRELATIONS ----------

@task
def correlations(df):
    """Compute Pearson correlations with Bonferroni correction."""
    logger = get_run_logger()

    numeric_cols = [
        "GDP per capita",
        "Social support",
        "Healthy life expectancy",
        "Freedom to make life choices",
        "Generosity",
        "Perceptions of corruption"
    ]

    adjusted_alpha = 0.05 / len(numeric_cols)
    logger.info(f"Adjusted alpha (Bonferroni): {adjusted_alpha:.4f}")

    results = {}
    for col in numeric_cols:
        clean = df[["Happiness score", col]].dropna()
        corr, p_value = stats.pearsonr(clean["Happiness score"], clean[col])
        results[col] = {"corr": corr, "p_value": p_value}
        logger.info(
            f"{col}: r={corr:.3f}, p={p_value:.4f}, "
            f"significant={'YES' if p_value < 0.05 else 'NO'}, "
            f"after Bonferroni={'YES' if p_value < adjusted_alpha else 'NO'}"
        )

    strongest = max(
        results,
        key=lambda col: abs(results[col]["corr"])
        if results[col]["p_value"] < adjusted_alpha else 0
    )

    return df, strongest


# ---------- SUMMARY ----------

@task
def summary_report(df, strongest, p_value_pandemic):
    """Log a human-readable summary of all key findings."""
    logger = get_run_logger()

    total_countries = df["Country"].nunique()
    total_years = df["year"].nunique()
    logger.info(f"Dataset: {total_countries} countries across {total_years} years")

    by_region = df.groupby("Regional indicator")["Happiness score"].mean().sort_values(ascending=False)
    logger.info(f"Top 3 regions:\n{by_region.head(3)}")
    logger.info(f"Bottom 3 regions:\n{by_region.tail(3)}")

    if p_value_pandemic < 0.05:
        logger.info(f"2019 vs 2020: Significant difference (p={p_value_pandemic:.4f}) — "
                    "pandemic likely affected global happiness.")
    else:
        logger.info(f"2019 vs 2020: No significant difference (p={p_value_pandemic:.4f}) — "
                    "pandemic did not significantly affect global happiness.")

    logger.info(f"Strongest predictor of happiness (Bonferroni-corrected): {strongest}")

    return df


# ---------- FLOW ----------

@flow
def happiness_pipeline():
    """Main Prefect flow — orchestrates all analysis tasks in order."""
    merged = load_data()
    descriptive_stats(merged)
    visualizations(merged)
    df, p_value_pandemic = hypothesis_testing(merged)
    df, strongest = correlations(merged)
    summary_report(df, strongest, p_value_pandemic)


if __name__ == "__main__":
    happiness_pipeline()
