# Candy Rush

## Team Members

- Kira Baker
- Elias Ghiz
- Christopher Snook
- Rishi Burt-Iyer

## Problem Statment

Our group is investigating whether candy sold in a country (with parameters like sugar, ingredients, additives, processing level) is correlated or associated with the country’s happiness rate. True purchased candy data is proprietary, so we plan to use the countries where each candy product is being sold as a stand in for availability, and we acknowledge this as a limitation.

## Data Sources with URL and Description

### Open Food Facts

- **URL:** https://world.openfoodfacts.org/data
- **Size:** 15 GB
- **Description:** Crowd-sourced global food products, which we will filter to only candy in our project. Has 88 columns with information such as url, creator, quantities, origins, cities, etc, and then an additional 100 columns of additives and ingredients columns.

### World Happiness Report

- **URL:** https://worldhappiness.report/data
- **Description:** Has 13 columns with features like Year, Rank, Country Name, and explanatory reasoning columns.

## Schema
### Open Food Facts

- **Number of Columns:** 211
- As a group, we decided the 10 columns listed below will be the most useful to make our statement. These nine columns have the most important data to make a good comparison between goods sold in different countries and their correlation to the happiness scale.

### Open Food Facts

| Column | Data Type | Description |
|---|---|---|
| `code` | String | Product id |
| `product_name` | String | Name of product |
| `categories_tags` | String | Category of product |
| `countries_tags` | String | Countries where the product is sold |
| `ingredients_tags` | String | Ingredients in the product |
| `sugars_100g` | Double | Grams of sugar per 100 grams |
| `additives_n` | Integer | Number of additives in the product |
| `additives_tags` | String | Types of additives in the product |
| `nova_group` | Integer | Level of food processing 1-4 scale |
| `food_group_tags` | String | Level of food processing 1-4 scale |

### World Happiness Report

| Column | Data Type | Description |
|---|---|---|
| `Year` | Integer | Year of observation |
| `Rank` | Integer | National happiness ranking |
| `Country name` | String | Name country |
| `Life evaluation (3-year average)` | Double | Average national happiness over three years |
| `Lower whisker` | Double | Lower confidence interval bound |
| `Upper whisker` | Double | Upper confidence interval bound |
| `Log GDP per capita` | Double | Contribution of GDP per capita to happiness |
| `Social support` | Double | Contribution of social support to happiness |
| `Healthy life expectancy` | Double | Healthy life expectancy |
| `Freedom to make life choices` | Double | Personal freedom |
| `Generosity` | Double | Generosity |
| `Perceptions of corruption` | Double | Perceived corruption |
| `Dystopia + residual` | Double | Baseline happiness plus unexplained variation |

### Repo Structure

```text
├── README.md
├── requirements.txt
├── image.png
├── image-1.png
├── image-2.png
├── image-3.png
├── image_04.png
├── HW3_Submission.md
├── data/
│   ├── open_food_facts.csv
│   └── world_happiness.xlsx
└── notebooks/
│   └── 01_create_write_candy_happiness_rdds.ipynb
│   └── 03_eda_nova_by_happiness_tier_and_country.ipynb
│   └── 02_eda_sugar_vs_happiness.ipynb
│   └── 04_eda_ingredients_by_happiness_tier.ipynb
```

01_create_write_candy_happiness_rdds.ipynb file creates two RDDs containing candy products and average happiness scores by country and saves them to the google cloud. The RDDs are made by filtering out candy products, and country names between the two datasets Open Food Facts and World Happiness Report.

03_eda_nova_by_happiness_tier_and_country.ipynb in this notebook we are comparing a countries happiness score to the NOVA processing level. We take the top 10 countries with the most candy products and visualizes the distribution of processing levels across happiness tiers.

02_eda_sugar_vs_happiness.ipynb in this notebook compares if happier countries sell candy with higher or lower average sugar content. We use Pearson and Spearman correlations to measure the relationship with happiness.

04_eda_ingredients_by_happiness_tier.ipynb this notebook is the money maker. Here we look at which ingredients are more or less common in the happier countries vs the least happy countries. We hope to narrow down the most important ingredients and how they influence the ratings.

### Order To Run 

In terminal run:
```text
git clone https://github.com/EliasGhiz/CandyRush.git
cd CandyRush
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```
Then run each notebook from top to bottom in Databricks
1. 01_create_write_candy_happiness_rdds.ipynb
2. 02_eda_sugar_vs_happiness.ipynb
3. 03_eda_nova_by_happiness_tier_and_country.ipynb
4. 04_eda_ingredients_by_happiness_tier.ipynb

