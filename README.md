# How Fast Do Consumer Financial Complaints Reach Companies?

A big data analysis of **19 million consumer complaints** from the U.S. Consumer Financial Protection Bureau (CFPB),
built with **PySpark and Spark MLlib**. Final project for the course *Big Data Analytics in Finance* (BFF4030),
University of Economics and Law, VNU-HCM.

**Question:** How long does it take for a complaint received by the CFPB to be sent to the company, how does this
differ by submission channel and financial product, and does it get longer when complaint volume rises?

> The code comments and notebook notes are written in Vietnamese. This README summarizes the project in English.

## Key findings

| Finding | Result |
|---|---|
| Data processed | 19,028,339 complaints (2011–2026), 5.77 GB CSV reduced to 102 MB Parquet |
| Data quality | 7,291 invalid rows removed, with a full row reconciliation (raw = removed + clean) |
| By channel | Web complaints are sent in 0.45 days on average; phone 3.07, referral 4.84, postal mail 4.93 days |
| By product | Credit reporting is fastest (0.22 days); mortgages take 3.73 days on average |
| Volume vs delay | No evidence that delays grow with volume (monthly correlation r = -0.36 over 180 months) |
| Model | Linear regression beat the mean baseline by 1.6% RMSE and won in 4 of 4 walk-forward splits, but R² is only about 0.03 |

**Takeaway:** delays come mainly from manual channels and loan products, and from occasional operational incidents,
not from high complaint volume. The model explains the direction of the differences but cannot predict the delay of
each single complaint.

![Average delay by channel and product](ket_qua/hinh1_kenh_sanpham.png)

## What the project does

1. **Data cleaning:** an 8-step cleaning process (text normalization, structure, type and business logic checks,
   de-duplication). Each step was tested by injecting known errors into real rows.
2. **Performance tuning:** measured CSV vs Parquet, caching and partition counts, and chose settings from the measurements.
3. **Feature engineering:** channel, product, day of week and workload features that only use information known on
   the day a complaint is received (no data leakage).
4. **Modeling:** linear regression and gradient boosted trees in Spark MLlib, compared with a mean baseline using a
   time-based split, walk-forward validation and an outlier sensitivity check.

## Files

| Path | Content |
|---|---|
| `project_bigdata.ipynb` | Notebook on one month of data (September 2025, 503,847 complaints) |
| `project_bigdata_job.py` | Spark job on the full dataset |
| `cat_thang.py` | Script that cuts one month from the full CSV |
| `du_lieu/` | Data source notes and a 1,000-row sample of the clean table |
| `ket_qua/` | Charts |
| `nhat_ky/job_chinh.log` | Log of the full run (about 3 minutes on 2 cores) |

## How to run

Requirements: Python 3, Java 11 or 17, PySpark 3.5.

```bash
pip install pyspark==3.5.1 pandas matplotlib
# 1. Download complaints.csv into du_lieu_goc/ (see du_lieu/LAY_DU_LIEU.md)
# 2. Cut one month for the notebook
python cat_thang.py du_lieu_goc/complaints.csv 2025-09 du_lieu_goc/thang_2025_09.csv
# 3. Run the notebook, then the full job
spark-submit --master local[2] --driver-memory 2g project_bigdata_job.py \
    --vao du_lieu_goc/complaints.csv --ra ket_qua_job
```

## Data

[CFPB Consumer Complaint Database](https://www.consumerfinance.gov/data-research/consumer-complaints/), a public
U.S. government dataset. The raw data (5.77 GB) is not included in this repository.

## Note on AI use

Claude (Anthropic) was used to suggest the notebook structure and PySpark code and to help debug the environment.
I downloaded the data, ran all code, checked every number and wrote the analysis.
