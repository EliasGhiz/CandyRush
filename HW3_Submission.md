# Group HW3: Candy Rush — EDA, Visualization and Spark Efficiency

**Group Members:** Kira Baker, Rishi Burt-Iyer, Elias Ghiz, Christopher Snook

**Project goal:** Test whether the candy sold in a country (sugar, ingredients, processing level) is associated with that country's happiness score. Open Food Facts lists the countries where each product is sold, which we use as a stand-in for availability (true sales data is proprietary). The World Happiness Report gives each country's happiness score. All results are associations, not causal effects.

---

## 1. GitHub Repository

https://github.com/EliasGhiz/CandyRush (graded branch: `main`)

## 2. Databricks Git Folder

https://8259553471058238.8.gcp.databricks.com/browse/folders/2127734914094691?o=8259553471058238

## 3. GCS Locations

Bucket: `gs://candy-rush-514202-openfoodfacts` (private, not public)

**Input (raw) data**

| Dataset | GCS location |
|---|---|
| Open Food Facts product export (tab-separated, gzipped) | `gs://candy-rush-514202-openfoodfacts/products.csv.gz` |
| World Happiness Report | `gs://candy-rush-514202-openfoodfacts/happiness.csv` |

**Pre-processed RDDs (written by `01_create_write_candy_happiness_rdds`)**

| RDD | GCS location | Contents |
|---|---|---|
| `candy_by_country` | `gs://candy-rush-514202-openfoodfacts/preprocessed/candy_by_country/` | One line per (country, candy product): `country, code, product_name, sugars_100g, nova_group, additives_n, ingredients_tags, additives_tags` (357,044 rows) |
| `happiness_by_country` | `gs://candy-rush-514202-openfoodfacts/preprocessed/happiness_by_country/` | One line per country: `country, average happiness score` (167 countries; 158 match Open Food Facts) |

## Notebooks and Run Order

All processing uses RDDs. Each EDA notebook loads the pre-processed RDDs from GCS with `sc.textFile()`.

| # | Notebook | What it does |
|---|---|---|
| 1 | `01_create_write_candy_happiness_rdds.ipynb` | (HW2) Filters Open Food Facts to candy, explodes countries, standardizes country names, averages happiness per country, and saves both RDDs to GCS |
| 2 | `02_eda_sugar_vs_happiness.ipynb` | Q1: Do happier countries sell candy with more or less sugar? |
| 3 | `03_eda_nova_by_happiness_tier_and_country.ipynb` | Q4: How does processing level (NOVA 1–4) vary across happiness tiers and the top 10 countries? |
| 4 | `04_eda_ingredients_by_happiness_tier.ipynb` | Q2: Which ingredients are over- or under-represented in the happiest vs. least happy countries? |

---

## 4. Efficiency Improvements

Cell numbers count every cell (code and markdown) from the top of the notebook. Each change is explained in a markdown cell next to the code, and each notebook ends with an **Efficiency** summary cell.

| # | Notebook | Cell | What we changed | Why / how much it helps |
|---|---|---|---|---|
| 1 | `01_create_write_candy_happiness_rdds` | 3 | **Project early:** each line is parsed into only the 10 needed columns (out of 211). Malformed lines are dropped right away. | Every later step carries 10 fields instead of 211, so far less memory and serialization per row |
| 2 | `01_create_write_candy_happiness_rdds` | 4 | **Filter early:** non-candy products are removed before the country `flatMap`. | The explode only runs on candy rows, not on the full ~4.9M-product file |
| 3 | `01_create_write_candy_happiness_rdds` | 4, 5 | **`cache()`** on `candy`, `candy_by_country` and `happiness_by_country` | These are reused by the count, match check, join check and save, so the 13 GB file is read from GCS once instead of several times |
| 4 | `01_create_write_candy_happiness_rdds` | 5 | **`reduceByKey`** with `(sum, count)` pairs to average happiness per country | Combines values inside each partition before the shuffle, unlike `groupByKey` |
| 5 | `01_create_write_candy_happiness_rdds` | 8 | **`coalesce(1)`** on the small happiness RDD before saving | Writes one output file without a full shuffle (`repartition` would shuffle) |
| 6 | `02_eda_sugar_vs_happiness` | 4–5 | **Filter and project early:** `parse_sugar` keeps only `(country, sugar)` and drops missing or impossible (<0 or >100 g) values | 45,181 of 357,044 rows (12.7%) dropped before any shuffle. Each remaining row shuffles 2 fields instead of 8, including long ingredient strings |
| 7 | `02_eda_sugar_vs_happiness` | 7–8 | **Broadcast variable** for the happiness lookup (about 167 countries) instead of `rdd.join()` | The big candy RDD never moves. Measured in cell 21: `join()` 1.81 s vs. broadcast 1.07 s, a **1.7× speed-up** |
| 8 | `02_eda_sugar_vs_happiness` | 9–10 | **`aggregateByKey`** running `(sum, count)` instead of `groupByKey` | Map-side combine sends one pair per country per partition. Measured in cell 21: `groupByKey` 1.66 s vs. `aggregateByKey` 1.05 s, a **1.6× speed-up** |
| 9 | `02_eda_sugar_vs_happiness` | 4, 10 | **`cache()`** on `sugar_by_product` and `country_sugar` | Reused for counts, correlation, tiers and charts, so it's computed once. `unpersist()` in cell 21 clears the cache so timings are fair |
| 10 | `03_eda_nova_by_happiness_tier_and_country` | 5–6 | **Project/filter early + broadcast:** keep only `(country, nova)`, drop rows with no valid NOVA. The country → tier lookup is broadcast instead of joined | No shuffle join of the candy RDD, and only 2 small fields per row |
| 11 | `03_eda_nova_by_happiness_tier_and_country` | 7–10 | **`reduceByKey`** instead of `groupByKey` for (country, NOVA) counts, and **`cache()`** on `counts` (reused by both pivots) | Measured in cell 10: `groupByKey` **[TODO] s** vs. `reduceByKey` **[TODO] s** (**[TODO]× faster**) |
| 12 | `03_eda_nova_by_happiness_tier_and_country` | 14 | **`takeOrdered(10)`** to get the top 10 countries | Avoids sorting and collecting the whole RDD |
| 13 | `04_eda_ingredients_by_happiness_tier` | 4 | **Project early:** `parse_candy` keeps only `(country, ingredients_tags)` | Later shuffles carry 2 fields instead of 8 |
| 14 | `04_eda_ingredients_by_happiness_tier` | 6 | **De-duplicate per product** with `set()`. Products with no English tags and countries with < 30 products are dropped before the `flatMap`. **Broadcast** happiness, eligible-country counts and tiers | Fewer (country, ingredient) pairs are generated, and no joins or shuffles are needed for the lookups |
| 15 | `04_eda_ingredients_by_happiness_tier` | 7–8 | **`cache()`** on `candy_tier` and `result`. **`reduceByKey`** for all counts | Measured in cell 10: `groupByKey` **[TODO] s** vs. `reduceByKey` **[TODO] s** (**[TODO]× faster**) |

## 5. Cluster Specification

All notebooks were run on **Candy_Rush Cluster 3**, our team's dedicated (non-serverless) cluster.

| Setting | Value |
|---|---|
| Compute name | Candy_Rush Cluster 3 |
| Databricks Runtime | 18 (Scala 2.13, Spark 4.1.0) |
| Workers | 0 (single node, no autoscaling) |
| Driver node type | n2-standard-4 (16 GB memory, 4 cores) |
| Worker node type | None (single node: the driver runs all tasks) |
| Spark configuration changes | None. Default settings were used. |
| Cluster libraries | `matplotlib`, `numpy` (from `requirements.txt`) |



---

## 6. EDA and Visualization Results

### 6.1 Sugar vs. happiness (Q1)

- **Analytics goal:** Do happier countries sell candy with higher or lower average sugar?
- **Notebook:** `02_eda_sugar_vs_happiness.ipynb`
- **Method:** Filter to valid sugar values → broadcast happiness lookup → `aggregateByKey` average sugar per country (countries with ≥ 30 products) → Pearson and Spearman correlation with `pyspark.mllib.stat.Statistics.corr` → happiness quartiles → scatter plot and bar chart.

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

- **Analytics goal:** How does the processing level of candy (NOVA 1 = unprocessed … 4 = ultra-processed) vary across happiness tiers and across the 10 countries with the most candy products?
- **Notebook:** `03_eda_nova_by_happiness_tier_and_country.ipynb`
- **Method:** Countries are split into 4 equal tiers by happiness score. `(country, nova)` pairs are counted with `reduceByKey`, then rolled up to (tier, NOVA). This is the RDD version of `groupBy().pivot().count()`. Results are shown as 100% stacked bar charts.

**Screenshots:** [TODO]

**Results:** [TODO]

**Narrative:** [TODO]

### 6.3 Ingredients over-/under-represented by happiness tier (Q2)

- **Analytics goal:** Which ingredients are more or less common in candy sold in the happiest quartile of countries vs. the least happy quartile?
- **Notebook:** `04_eda_ingredients_by_happiness_tier.ipynb`
- **Method:** Countries with ≥ 30 candy products are ranked into happiness quartiles (`sortBy` + `zipWithIndex`, the RDD version of `ntile(4)`). Each product's ingredient tags are split and de-duplicated. For each country we compute the share of products containing each ingredient, then average those shares within each tier so every country counts equally. Difference = happiest-tier share − least-happy-tier share, in percentage points. Ingredients under 2% in both tiers are ignored.

**Screenshots:** [TODO]

**Results:** [TODO]

**Narrative:** [TODO]

---

## Limitations

- The data shows candy **sold** (listed) in a country, not what people eat.
- Open Food Facts is crowd-sourced and skewed toward France, the US and Germany. We set a minimum of 30 products per country to reduce noise from sparse countries.
- 9 of 167 happiness countries had no matching candy data and were dropped (e.g. Eswatini, Lesotho, Malawi, South Sudan).
- All findings are associations, not causal claims.
