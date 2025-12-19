## Housing Analytics

This repository contains a full pipeline for cleaning, structuring, and analyzing the HouseTS housing dataset. It starts from the raw Kaggle CSV file and ends with clean tables and PySpark outputs that can run on a cloud cluster.

## Team Members
- Ivan Selvan
- Jenil Kathrotia
- Jaafar Benkhaled
- Aaron Mundanikunathil
- Matija Malisic

## Dataset Description
From March 2012 to December 2023, this dataset collects monthly housing price data for about 6,000 ZIP codes spread across 30 major U.S. metropolitan areas. With the addition of socioeconomic indicators, points of interest (POI) in each area, and other real estate metrics like sales volumes and indexes, it includes more than 890,000 records. We will use this dataset to explore trends, regional differences, and develop a model that predicts housing markets in the United States. 

## Repository Structure 

```bash
bravefalcons-HouseTS-housing/
│
├── artifacts/                     
├── data/                          
├── out/                           
├── notebooks/                      
│   ├── PA5_EnvSetup_Colab_Notebook.ipynb
│   ├── Jaafar_Sprint5_PySpark_Tables.ipynb
│   └── others...
├── scripts/                        
├── .gitignore
├── README.md
├── config.txt                      
├── data_cleaning_skinnytable.py    
├── make_histogram.sh               
├── report.md                      
└── run_pa4.sh                     
```
## How to Run the Pipeline
---

### 1. Get the Dataset

- Download the HouseTS dataset from Kaggle:  
  https://www.kaggle.com/datasets/shengkunwang/housets-dataset

- Place the CSV file into:

  - data/HouseTS.csv
   
### 2. Run the UNIX Cleaning Pipeline
This step fixes formatting issues in the raw dataset  
(missing values, inconsistent delimiters, irregular characters, shifted fields, etc.).

- Run:

```bash
bash run_pa4.sh data/HouseTS.csv
```
- This produces cleaned outputs in the out/ folder:
```bash
  out/
  ├── normalized.tsv
  ├── clean_valid.tsv
  ├── invalid_counts.tsv
  ├── skinny.tsv
  ├── freq_<column>.tsv
  └── top_<column>_10.tsv
      
  logs/
  └── last_run.log
```
- clean_valid.tsv is the main file needed for the next stage.

### 3. Run the PySpark Pipeline
  
- This stage organizes the cleaned dataset into Parquet tables and produces additional analysis outputs
  
  ### 3.1 Prepare Spark Environment
  - Open the notebook:
      
    - notebooks/PA5_EnvSetup_Colab_Notebook.ipynb
      
  - This notebook installs PySpark and creates a Spark session.
    
   ### 3.2 Create Skinny Table
       
   - Run: 
    
     - spark-submit data_cleaning_skinnytable.py
    
    - Output:
    
      - skinny_table.parquet
    
   ### 3.3 Generate Analysis Tables
    
    - Open:
        
          notebooks/Jaafar_Sprint5_PySpark_Tables.ipynb
    
     - This notebook generates: 
        ```bash
          artifacts/
          ├── frequency_city_full_csv/
          ├── frequency_city_full_parquet/
          ├── top10_city_full_by_median_sale_price_csv/
          └── top10_city_full_by_median_sale_price_parquet/
        ```
    - These files provide frequency counts and Top-10 rankings by median sale price. 
    

      
