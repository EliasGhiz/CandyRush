# Group HW3: Candy Rush EDA, Visualizations and Spark Efficiency

**Group Members:** Kira Baker, Rishi Burt-Iyer, Elias Ghiz, Christopher Snook

**Project goal:** We want to see whether the candy sold in a country (sugar, ingredients, processing level) is associated with that country's happiness score. Real sales data is proprietary, so we use the countries Open Food Facts lists for each product as a stand-in for what's available there. Happiness scores come from the World Happiness Report. Everything below is association, not cause.

---

## 1. GitHub Repository

https://github.com/EliasGhiz/CandyRush (graded branch: `main`)

## 2. Databricks Git Folder

https://8259553471058238.8.gcp.databricks.com/browse/folders/1234412146050551?o=8259553471058238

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

Cell numbers count every cell (code and markdown) from the top of each notebook. Every change has a markdown cell next to it explaining it. Notebooks 01, 03 and 04 also end with an Efficiency summary cell, and notebook 02 has its timing results in cell 19.

| # | Notebook | Cell | What we changed | Why it helps / how much |
|---|---|---|---|---|
| 1 | `01_create_write_candy_happiness_rdds` | 3 | Project early: each line is parsed into just the 10 columns we need (out of 211), and broken lines are dropped | each step only has to bring 10 columns instead of 211, so much less compute is required |
| 2 | `01_create_write_candy_happiness_rdds` | 4 | Filter early: noncandy products are removed before the `flatMap` that splits out countries | The split only runs on candy rows instead of the full file |
| 3 | `01_create_write_candy_happiness_rdds` | 4, 5 | `cache()` on `candy`, `candy_by_country` and `happiness_by_country` | We only have to read the 13gb file from GCS once |
| 4 | `01_create_write_candy_happiness_rdds` | 5 | `reduceByKey` with (sum, count) pairs to average happiness per country | Values are combined inside each partition before the shuffle, which `groupByKey` doesn't do |
| 5 | `01_create_write_candy_happiness_rdds` | 8 | `coalesce(1)` on the small happiness RDD before saving | Writes one output file without a full shuffle (`repartition` would shuffle) |
| 6 | `02_eda_sugar_vs_happiness` | 4, 5 | Filter and project early: `parse_sugar` keeps only (country, sugar) and drops missing or impossible values (below 0 or above 100 g) | 45,181 of 357,044 rows (12.7%) are gone before any shuffle, and the rest shuffle 2 fields instead of 8 |
| 7 | `02_eda_sugar_vs_happiness` | 7, 8 | Broadcast variable for the happiness lookup (about 167 countries) instead of `rdd.join()` | The candy RDD never gets shuffled. Timed in cell 20: `join()` 1.81 s vs. broadcast 1.07 s, **1.7x faster** |
| 8 | `02_eda_sugar_vs_happiness` | 9, 10 | `aggregateByKey` with a running (sum, count) instead of `groupByKey` | Each partition sends one pair per country instead of every value. Timed in cell 20: `groupByKey` 1.66 s vs. `aggregateByKey` 1.05 s, **1.6x faster** |
| 9 | `02_eda_sugar_vs_happiness` | 4, 10 | `cache()` on `sugar_by_product` and `country_sugar` | Used for the counts, correlation, tiers and charts, so they're only computed once. Cell 20 calls `unpersist()` first so the timings are fair |
| 10 | `03_eda_nova_by_happiness_tier_and_country` | 5, 6 | Early Filtering: To lower the amount of data being processed we filtered just for relivant data. Early Projection: The only two kept columns were country and nova_group. Broadcast Variables: To send the happiness tier to each worker we used the .broadcast() | Projection optimizes memory usage and data movement. With the broadcast we dont have to using a distributed join and shuffling the candy dataset |
| 11 | `03_eda_nova_by_happiness_tier_and_country` | 7-10 | Reducing Shuffling: We used reduceByKey() instead of groupByKey() since reduceByKey is more efficient. Both pivots reuse the same counts, so we cache them | `reduceByKey` adds up the counts inside each partition before the shuffle, and the cache means we read from GCS only once.  `groupByKey`1.32s vs. `reduceByKey` 0.82s (**1.6x faster**) |
| 12 | `03_eda_nova_by_happiness_tier_and_country` | 14 | Top 10 Selection: we just take the countries with the most candy products | We dont want to sort and collect the entire RDD |
| 13 | `04_eda_ingredients_by_happiness_tier` | 4 | Project early: `parse_candy` keeps only (country, ingredients_tags) | Later shuffles carry 2 fields instead of 8 |
| 14 | `04_eda_ingredients_by_happiness_tier` | 6 | Each product's tags become a `set()` so an ingredient counts once per product. Products with no English tags and countries with fewer than 30 products are dropped before the `flatMap`. Happiness, product counts and tiers are broadcast | Fewer (country, ingredient) pairs, and no joins or shuffles for the lookups |
| 15 | `04_eda_ingredients_by_happiness_tier` | 7, 8 | `cache()` on `candy_tier` and `result`, and `reduceByKey` for all the counts | Timed in cell 10: `groupByKey` reduceByKey: 3.8s
groupByKey : 4.4s |

## 5. Cluster Specification

We ran every notebook on our team's 2 clusters, **Candy_Rush Cluster 3** and **Candy_Rush Cluster 1**.

## Cluster Specification: Candy_Rush Cluster 3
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

## Cluster Specification: Candy_Rush Cluster 1

| Setting | Value |
|---|---|
| Compute name | Candy_Rush Cluster 1 |
| Databricks Runtime | 18 LTS (Scala 2.13, Spark 4.1.0), Photon acceleration on |
| Workers | 2–3 (autoscaling enabled, min 2 / max 3) |
| Worker node type | c3-standard-4-lssd (16 GB memory, 4 cores) |
| Total capacity | 32–48 GB memory, 8–12 cores (5–7 DBU/h) |
| Auto-termination | After 10 minutes of inactivity |
| Cluster libraries | `matplotlib`, `numpy` (from `requirements.txt`) |


## 6. EDA and Visualization Results

### 6.1 Sugar vs. happiness (Q1)

- **Analytics goal:** Do happier countries sell candy with higher or lower average sugar?
- **Notebook:** `02_eda_sugar_vs_happiness.ipynb`
- **Method:** Drop products without a valid sugar value, look up each country's happiness with a broadcast variable, average sugar per country with `aggregateByKey` (countries with at least 30 products), get the Pearson and Spearman correlations with `pyspark.mllib.stat.Statistics.corr`, compare happiness quartiles, and plot a scatter plot and a bar chart.

**Screenshots:** ![alt text](image-2.png)![alt text](image-3.png)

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

**Interpretation:** There is a **weak positive relationship**: happier countries tend to sell slightly sweeter candy. The effect is small. Pearson and Spearman agree closely, so a few outlier countries are not driving the result. The spread within each group is wide: among the happiest countries, sugar ranges from 33.6 g (Iceland) to 41.1 g (Israel), and among the least happy, from 27.7 g (Lebanon) to 43.9 g (Madagascar).

**Limitations:**
- This shows **association, not cause**.
- The data shows what is **sold, not what is eaten**.
- Open Food Facts is crowd-sourced and skewed toward France, the US and Germany.
- Countries with fewer than 30 candy pruducts with sugar data were excluded. Some remaining countries are only just above that line, such as Cambodia (35) and Madagascar (37), so their averages are less reliable.
- Wealthier countries tend to be happier and may have more products listed, so national wealth or data coverage could explain part of the pattern.

**Results on our cluster (cell 19):**
| Comparison | Slower | Faster | Speed-up |
|---|---|---|---|
| groupByKey vs aggregateByKey | 1.66 s | 1.05 s | 1.6× |
| rdd.join() vs broadcast lookup | 1.81 s | 1.07 s | 1.7× |

### 6.2 Processing level (NOVA) by happiness tier and top countries (Q4)

- **Analytics goal:** How does the processing level of candy (NOVA 1 = unprocessed up to 4 = very processed) change across happiness tiers, and across the 10 countries with the most candy products?
- **Notebook:** `03_eda_nova_by_happiness_tier_and_country.ipynb`
- **Method:** Split countries into 4 equal tiers by happiness score. Count (country, NOVA) pairs with `reduceByKey`, then roll them up to (tier, NOVA). This is the RDD version of `groupBy().pivot().count()`. The results are shown as 100% stacked bar charts.

**Screenshots:**
 ![alt text](image.png) ![alt text](image-1.png)

**Results:**

NOVA share by happiness tier (product counts, so countries with more products weigh more):

| Tier | Products | NOVA 1 | NOVA 2 | NOVA 3 | NOVA 4 |
|---|---|---|---|---|---|
| Tier 1 (least happy) | 1,746 | 0.2% | 11.5% | 7.3% | 81.0% |
| Tier 2 | 6,226 | 0.2% | 6.2% | 6.2% | 87.4% |
| Tier 3 | 11,356 | 0.3% | 3.7% | 6.4% | 89.6% |
| Tier 4 (most happy) | 209,877 | 0.2% | 11.8% | 8.7% | 79.3% |

NOVA share for the 10 countries with the most candy products (happiest first):

| Country | Products | NOVA 1 | NOVA 2 | NOVA 3 | NOVA 4 |
|---|---|---|---|---|---|
| Netherlands | 4,033 | 0.5% | 4.2% | 8.4% | 86.9% |
| Switzerland | 6,170 | 0.2% | 10.7% | 9.9% | 79.2% |
| Canada | 3,715 | 0.0% | 18.0% | 6.2% | 75.8% |
| United States | 56,106 | 0.1% | 5.6% | 7.4% | 86.8% |
| Belgium | 5,183 | 0.4% | 11.0% | 7.9% | 80.7% |
| Germany | 19,209 | 0.3% | 8.9% | 10.1% | 80.7% |
| United Kingdom | 8,417 | 0.1% | 6.7% | 9.1% | 84.0% |
| France | 71,583 | 0.3% | 16.3% | 10.1% | 73.3% |
| Spain | 11,089 | 0.3% | 21.9% | 6.3% | 71.5% |
| Italy | 8,403 | 0.5% | 24.2% | 6.9% | 68.4% |

**Narrative:** Most candy is ultra-processed no matter how happy the country is. NOVA 4 makes up 79-90% of products in every tier, and NOVA 1 is almost zero everywhere. There's no steady trend with happiness: the NOVA 4 share goes up from Tier 1 (81%) to Tier 3 (90%), then drops back down in Tier 4 (79%), which is the lowest of all four. The tiers are also very uneven in size. Tier 4 has about 92% of all the products, and France and the US alone make up about 61% of it, so Tier 4 mostly reflects those two countries.

The country chart shows more difference between countries than between tiers. Italy (68%), Spain (72%) and France (73%) have the lowest NOVA 4 shares and the most NOVA 2 (16-24%), while the Netherlands and the US are the highest at about 87%. This seems more likely to be a regional difference (Southern Europe vs. the rest of the world) than because of hapiness.The Netherlands and Italy are far apart on processing but both in the happiest tier. Like the other questions, this is based on what Open Food Facts lists, which is heavily weighted toward France and the US.

### 6.3 Ingredients over or underrepresented by happiness tier (Q2)

- **Analytics goal:** Which ingredients are more or less common in candy sold in the happiest quartile of countries vs. the least happy quartile?
- **Notebook:** `04_eda_ingredients_by_happiness_tier.ipynb`
- **Method:** Rank countries with at least 30 candy products into happiness quartiles (`sortBy` and `zipWithIndex`, the RDD version of `ntile(4)`). Split each product's ingredient tags and remove duplicates. For each country, find the share of its products that contain each ingredient, then average those shares within each tier so every country counts the same. The difference is the happiest tier's share minus the least happy tier's share, in percentage points. Ingredients under 2% in both tiers are left out.

**Screenshots:** ![alt text](image_04.png)

**Results:** Aspects that are more common in the happiest tier (about +7 to +11 points): natural flavouring (~11), fruit (~11), water (~9), monosaccharide (~9), minerals, glucose, starch, syrup, vegetable (~7 each), and cocoa butter (~7).

Aspects and inclusions that are most common in the least happy tier (about −3 to −5.5 points): e500ii and cocoa powder (~−5.5), dairy (~−4.7), e503 and e503ii, vanillin, wheat flour, palm oil, e450i, and whey powder (~−3.5).

The gaps are modest. The largest is about 11 percentage points, which means 11 more candies out of every 100 contain that ingredient. The happiest-tier gaps are about twice the size of the least happy tier gaps.

This pattern suggests that the ingredient lists point to different kinds of products, not just different recipes.

**Narrative:** The ingredient differences are modest (at most about 11 percentage points), and they point to different kinds of candy more than to different recipes. Candy sold in the happiest tier is more likely to list fruit, flavouring, water, glucose, syrup and starch, which are typical of gummies, jellies and fruit sweets. Candy in the least happy tier is more likely to list cocoa powder, dairy, whey, wheat flour, vanillin and the raising agents E500ii and E503, which are typical of chocolate, wafer and baked products. We did not check this against product categories, so it is a hypothesis.

This fits our other results. In Q1, the happiest quartile had the highest average sugar (37.7 g vs. 34.3 g per 100 g), and glucose, syrup and monosaccharide, which are sugars. Baked and cocoa based products are likely to have less sugar per 100 g, which would be consistent with the least happy tier's lower average. It also fits Q4: the NOVA analysis showed that 79-90% of candy is very processed in every tier, so the different ingredient mixes do not produce different processing levels. Q4 also found larger differences between countries(Italy, Spain and France vs. the Netherlands and the US)than between happiness tiers, which supports reading the ingredient gaps as regional market differences and not as an effect of happiness. One difference in method: Q4 counted products, so France and the US dominated its top tier, while Q2 weights every country equally, so its results describe a typical country, not a typical product.

---

## Limitations

- The data shows candy that's sold (listed) in a country, not what people actually eat.
- Open Food Facts is crowd sourced and skewed toward France, the US and Germany. We required at least 30 products per country to cut down on noise from countries with very little data.
- 9 of the 167 happiness countries had no matching candy data and were dropped (for example Eswatini, Lesotho, Malawi and South Sudan).
- All of these findings are associations, not causal claims.
