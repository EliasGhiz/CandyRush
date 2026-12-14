# Group HW3: Candy Rush EDA, Visualizations and Spark Efficiency

**Group Members:** Kira Baker, Rishi Burt-Iyer, Elias Ghiz, Christopher Snook

**Project goal:** We want to see whether the candy sold in a country (sugar, ingredients, processing level) is associated with that country's happiness score. Real sales data is proprietary, so we use the countries Open Food Facts lists for each product as a stand-in for what's available there. Happiness scores come from the World Happiness Report. Everything below is association, not cause.

---

## 1. GitHub Repository

https://github.com/EliasGhiz/CandyRush (graded branch: `main`)

## 2. Databricks Git Folder

https://8259553471058238.8.gcp.databricks.com/browse/folders/2127734914094691?o=8259553471058238

## 3. GCS Locations

Bucket: `gs://candy-rush-514202-openfoodfacts` (private)

**Input (raw) data**

| Dataset | GCS location |
|---|---|
| Open Food Facts export (tab separated, gzipped) | `gs://candy-rush-514202-openfoodfacts/products.csv.gz` |
| World Happiness Report | `gs://candy-rush-514202-openfoodfacts/happiness.csv` |

**Preprocessed RDDs (written by `01_create_write_candy_happiness_rdds`)**

| RDD | GCS location | Contents |
|---|---|---|
| `candy_by_country` | `gs://candy-rush-514202-openfoodfacts/preprocessed/candy_by_country/` | One line per (country, candy product): `country, code, product_name, sugars_100g, nova_group, additives_n, ingredients_tags, additives_tags`. 357,044 rows. |
| `happiness_by_country` | `gs://candy-rush-514202-openfoodfacts/preprocessed/happiness_by_country/` | One line per country: `country, average happiness score`. 167 countries, 158 of which match Open Food Facts. |

## Notebooks and Run Order

Everything is done with RDDs, and each EDA notebook loads the preprocessed RDDs from GCS with `sc.textFile()`.

| # | Notebook | What it does |
|---|---|---|
| 1 | `01_create_write_candy_happiness_rdds.ipynb` | (HW2) Filters Open Food Facts to candy, splits each product into one row per country, cleans country names, averages happiness per country, and saves both RDDs to GCS |
| 2 | `02_eda_sugar_vs_happiness.ipynb` | Q1: Do happier countries sell candy with more or less sugar? |
| 3 | `03_eda_nova_by_happiness_tier_and_country.ipynb` | Q4: How does processing level (NOVA 1-4) change across happiness tiers and the top 10 countries? |
| 4 | `04_eda_ingredients_by_happiness_tier.ipynb` | Q2: Which ingredients are more or less common in the happiest vs. least happy countries? |

---

## 4. Efficiency Improvements

Cell numbers count every cell (code and markdown) from the top of each notebook. Every change has a markdown cell next to it explaining it, and each notebook ends with an Efficiency summary cell.

| # | Notebook | Cell | What we changed | Why it helps / how much |
|---|---|---|---|---|
| 1 | `01_create_write_candy_happiness_rdds` | 3 | Project early: each line is parsed into just the 10 columns we need (out of 211), and broken lines are dropped | Every step after this carries 10 fields instead of 211, so much less memory and serialization per row |
| 2 | `01_create_write_candy_happiness_rdds` | 4 | Filter early: non-candy products are removed before the `flatMap` that splits out countries | The split only runs on candy rows instead of the full 4.9M-product file |
| 3 | `01_create_write_candy_happiness_rdds` | 4, 5 | `cache()` on `candy`, `candy_by_country` and `happiness_by_country` | They're reused by the count, the match check and the save, so the 13 GB file is only read from GCS once |
| 4 | `01_create_write_candy_happiness_rdds` | 5 | `reduceByKey` with (sum, count) pairs to average happiness per country | Values are combined inside each partition before the shuffle, which `groupByKey` doesn't do |
| 5 | `01_create_write_candy_happiness_rdds` | 8 | `coalesce(1)` on the small happiness RDD before saving | Writes one output file without a full shuffle (`repartition` would shuffle) |
| 6 | `02_eda_sugar_vs_happiness` | 4, 5 | Filter and project early: `parse_sugar` keeps only (country, sugar) and drops missing or impossible values (below 0 or above 100 g) | 45,181 of 357,044 rows (12.7%) are gone before any shuffle, and the rest shuffle 2 fields instead of 8 |
| 7 | `02_eda_sugar_vs_happiness` | 7, 8 | Broadcast variable for the happiness lookup (about 167 countries) instead of `rdd.join()` | The candy RDD never gets shuffled. Timed in cell 21: `join()` 1.81 s vs. broadcast 1.07 s, **1.7x faster** |
| 8 | `02_eda_sugar_vs_happiness` | 9, 10 | `aggregateByKey` with a running (sum, count) instead of `groupByKey` | Each partition sends one pair per country instead of every value. Timed in cell 21: `groupByKey` 1.66 s vs. `aggregateByKey` 1.05 s, **1.6x faster** |
| 9 | `02_eda_sugar_vs_happiness` | 4, 10 | `cache()` on `sugar_by_product` and `country_sugar` | Used for the counts, correlation, tiers and charts, so they're only computed once. Cell 21 calls `unpersist()` first so the timings are fair |
| 10 | `03_eda_nova_by_happiness_tier_and_country` | 5, 6 | Early Filtering: To lower the amount of data being processed we filtered just for relivant data. Early Projection: The only two kept columns were country and nova_group. Broadcast Variables: To send the happiness tier to each worker we used the .broadcast() | Projection optimizes memory usage and data movement. With the broadcast we dont have to using a distributed join and shuffling the candy dataset |
| 11 | `03_eda_nova_by_happiness_tier_and_country` | 7-10 | Reducing Shuffling: We used reduceByKey() instead of groupByKey() since reduceByKey is more efficient. Both pivots reuse the same counts, so we cache them | `reduceByKey` adds up the counts inside each partition before the shuffle, and the cache means we read from GCS only once. Timed in cell 10: `groupByKey` **[TODO] s** vs. `reduceByKey` **[TODO] s** (**[TODO]x faster**) |
| 12 | `03_eda_nova_by_happiness_tier_and_country` | 14 | Top 10 Selection: we just take the countries with the most candy products | We dont want to sort and collect the entire RDD |
| 13 | `04_eda_ingredients_by_happiness_tier` | 4 | Project early: `parse_candy` keeps only (country, ingredients_tags) | Later shuffles carry 2 fields instead of 8 |
| 14 | `04_eda_ingredients_by_happiness_tier` | 6 | Each product's tags become a `set()` so an ingredient counts once per product. Products with no English tags and countries with fewer than 30 products are dropped before the `flatMap`. Happiness, product counts and tiers are broadcast | Fewer (country, ingredient) pairs, and no joins or shuffles for the lookups |
| 15 | `04_eda_ingredients_by_happiness_tier` | 7, 8 | `cache()` on `candy_tier` and `result`, and `reduceByKey` for all the counts | Timed in cell 10: `groupByKey` **[TODO] s** vs. `reduceByKey` **[TODO] s** (**[TODO]x faster**) |

## 5. Cluster Specification

We ran every notebook on our team's dedicated (non-serverless) cluster, **Candy_Rush Cluster 3**.

| Setting | Value |
|---|---|
| Compute name | Candy_Rush Cluster 3 |
| Databricks Runtime | 18 (Scala 2.13, Spark 4.1.0) |
| Workers | 0 (single node, no autoscaling) |
| Driver node type | n2-standard-4 (16 GB memory, 4 cores) |
| Worker node type | None, the driver runs all the tasks |
| Spark configuration changes | None, we used the defaults |
| Cluster libraries | `matplotlib`, `numpy` (from `requirements.txt`) |

---

## 6. EDA and Visualization Results

### 6.1 Sugar vs. happiness (Q1)

- **Analytics goal:** Do happier countries sell candy with higher or lower average sugar?
- **Notebook:** `02_eda_sugar_vs_happiness.ipynb`
- **Method:** Drop products without a valid sugar value, look up each country's happiness with a broadcast variable, average sugar per country with `aggregateByKey` (countries with at least 30 products), get the Pearson and Spearman correlations with `pyspark.mllib.stat.Statistics.corr`, compare happiness quartiles, and plot a scatter plot and a bar chart.

**Screenshots:** [TODO]

**Data coverage:** Of 357,044 candy rows, 311,863 (87.3%) had a valid sugar value; 45,181 (12.7%) were dropped for missing or invalid sugar. After keeping only countries with at least 30 candy products and a happiness score, **98 countries** remained.

**Correlation:** Pearson r = 0.18 and Spearman ρ = 0.19 across 98 countries.

**Happiness quartiles (each country counted once):**

| Quartile | Countries | Avg sugar (g / 100 g) |
|---|---|---|
| Tier 1 (least happy) | 25 | 34.3 |
| Tier 2 | 24 | 35.3 |
| Tier 3 | 25 | 33.3 |
| Tier 4 (most happy) | 24 | 37.7 |

The happiest quartile sells candy with about 3.4 g more sugar per 100 g than the least happy quartile, but the pattern isn't steady: Tier 3 has the *lowest* average. That matches the weak correlation. Most of the difference comes from the top quartile, not from a gradual rise.

**Interpretation:** There is a **weak positive relationship**: happier countries tend to sell slightly sweeter candy. The effect is small. Happiness explains only about 3% of the variation in average candy sugar (r² ≈ 0.03), and the relationship is not statistically significant at the 5% level. Pearson and Spearman agree closely, so a few outlier countries are not driving the result. The spread within each group is wide: among the happiest countries, sugar ranges from 33.6 g (Iceland) to 41.1 g (Israel), and among the least happy, from 27.7 g (Lebanon) to 43.9 g (Madagascar).

**Limitations:**
- This shows **association, not cause**.
- The data shows what is **sold, not what is eaten**.
- Open Food Facts is crowd-sourced and skewed toward France, the US and Germany.
- Countries with fewer than 30 candy products with sugar data were excluded. Some remaining countries are only just above that line, such as Cambodia (35) and Madagascar (37), so their averages are less reliable.
- Wealthier countries are both happier and better covered in Open Food Facts, so national wealth or data coverage may explain part of the pattern.

**Results on our cluster:**
| Comparison | Slower | Faster | Speed-up |
|---|---|---|---|
| groupByKey vs aggregateByKey | 1.66 s | 1.05 s | 1.6× |
| rdd.join() vs broadcast lookup | 1.81 s | 1.07 s | 1.7× |

### 6.2 Processing level (NOVA) by happiness tier and top countries (Q4)

- **Analytics goal:** How does the processing level of candy (NOVA 1 = unprocessed up to 4 = ultra-processed) change across happiness tiers, and across the 10 countries with the most candy products?
- **Notebook:** `03_eda_nova_by_happiness_tier_and_country.ipynb`
- **Method:** Split countries into 4 equal tiers by happiness score. Count (country, NOVA) pairs with `reduceByKey`, then roll them up to (tier, NOVA). This is the RDD version of `groupBy().pivot().count()`. The results are shown as 100% stacked bar charts.

**Screenshots:** [TODO]

**Results:** [TODO]

**Narrative:** [TODO]

### 6.3 Ingredients over- or under-represented by happiness tier (Q2)

- **Analytics goal:** Which ingredients are more or less common in candy sold in the happiest quartile of countries vs. the least happy quartile?
- **Notebook:** `04_eda_ingredients_by_happiness_tier.ipynb`
- **Method:** Rank countries with at least 30 candy products into happiness quartiles (`sortBy` and `zipWithIndex`, the RDD version of `ntile(4)`). Split each product's ingredient tags and remove duplicates. For each country, find the share of its products that contain each ingredient, then average those shares within each tier so every country counts the same. The difference is the happiest tier's share minus the least happy tier's share, in percentage points. Ingredients under 2% in both tiers are left out.

**Screenshots:** [TODO]

**Results:** [TODO]

**Narrative:** [TODO]

---

## Limitations

- The data shows candy that's sold (listed) in a country, not what people actually eat.
- Open Food Facts is crowd-sourced and skewed toward France, the US and Germany. We required at least 30 products per country to cut down on noise from countries with very little data.
- 9 of the 167 happiness countries had no matching candy data and were dropped (for example Eswatini, Lesotho, Malawi and South Sudan).
- All of these findings are associations, not causal claims.