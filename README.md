# 🌍 World Happiness Analysis Pipeline

An end-to-end data analysis pipeline that explores **10 years of World Happiness Report data (2015–2024)** across 150+ countries. Built with Python and orchestrated with Prefect.

**Author:** Vasili Solap

---

## Overview

This project goes beyond simple EDA — it implements a fully orchestrated Prefect pipeline with statistical hypothesis testing, Bonferroni-corrected correlations, and automated visualizations saved to disk.

---

## Pipeline Architecture

```
load_data()
    ↓
descriptive_stats()
    ↓
visualizations()          → outputs/happiness_histogram.png
    ↓                     → outputs/happiness_by_year.png
    ↓                     → outputs/gdp_vs_happiness.png
    ↓                     → outputs/correlation_heatmap.png
hypothesis_testing()
    ↓
correlations()            → Bonferroni-corrected Pearson r
    ↓
summary_report()
```

---

## Key Analyses

**Descriptive Statistics**
- Mean, median, std of happiness scores
- Trends by year and region

**Hypothesis Testing (t-test)**
- Pre-pandemic (2019) vs pandemic year (2020)
- Western Europe vs Sub-Saharan Africa

**Pearson Correlations with Bonferroni Correction**
- GDP per capita, Social support, Healthy life expectancy
- Freedom, Generosity, Perceptions of corruption

**Visualizations**
- Happiness score distribution (histogram)
- Score trends over time (boxplot by year)
- GDP per capita vs happiness (scatter)
- Feature correlation matrix (heatmap)

---

## Project Structure

```
world-happiness-analysis/
├── happiness_pipeline.py        # Prefect flow and tasks
├── requirements.txt
├── .gitignore
├── resources/
│   └── happiness_project/
│       ├── world_happiness_2015.csv
│       ├── world_happiness_2016.csv
│       └── ... (2015–2024)
└── outputs/                     # Generated at runtime
    ├── merged_happiness.csv
    ├── happiness_histogram.png
    ├── happiness_by_year.png
    ├── gdp_vs_happiness.png
    └── correlation_heatmap.png
```

---

## How to Run

```bash
# 1. Clone the repository
git clone https://github.com/VasiliSolap/world-happiness-analysis.git
cd world-happiness-analysis

# 2. Create virtual environment
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Run the pipeline
python happiness_pipeline.py
```

Outputs are saved to the `outputs/` directory.

---

## Tech Stack

| Tool | Purpose |
|------|---------|
| pandas | Data loading and aggregation |
| numpy | Numerical operations |
| matplotlib / seaborn | Visualizations |
| scipy.stats | t-tests, Pearson correlations |
| Prefect | Pipeline orchestration |

---

## Data Source

[World Happiness Report](https://worldhappiness.report/) — annual survey data covering 150+ countries, measuring happiness based on GDP, social support, life expectancy, freedom, generosity, and corruption perceptions.
