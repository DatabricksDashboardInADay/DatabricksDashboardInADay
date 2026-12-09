-- =======================================
-- SILVER: Streaming tables (Auto Loader)
-- =======================================
-- Date dimension (CSV -> silver streaming)
CREATE OR REFRESH STREAMING TABLE silver.dim_date AS
SELECT
  *
FROM
  STREAM read_files('/Volumes/${catalog}/bronze/raw/dim_date/', format => 'csv');

-- Store dimension (CSV -> silver streaming)
CREATE OR REFRESH STREAMING TABLE silver.dim_store AS
SELECT
  *
FROM
  STREAM read_files('/Volumes/${catalog}/bronze/raw/dim_store/', format => 'csv');

-- Customer dimension (CSV -> silver streaming)
CREATE OR REFRESH STREAMING TABLE silver.dim_customer AS
SELECT
  *
FROM
  STREAM read_files('/Volumes/${catalog}/bronze/raw/dim_customer/', format => 'csv');

-- Product dimension (CSV -> silver streaming)
CREATE OR REFRESH STREAMING TABLE silver.dim_product (
  CONSTRAINT target_margin EXPECT (cost_of_goods_usd <= list_price_usd * 0.4),
  CONSTRAINT valid_product_key EXPECT (product_key IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT positive_price EXPECT (list_price_usd > 0) ON VIOLATION FAIL UPDATE
) AS
SELECT
  *
FROM
  STREAM read_files('/Volumes/${catalog}/bronze/raw/dim_product/', format => 'csv')
UNION ALL
SELECT
  *
FROM
  STREAM read_files('/Volumes/${catalog}/bronze/raw/dim_product_pos_updates/', format => 'csv', schemaHints => 'product_key INT');

-- Coffee sales fact (Parquet -> silver streaming)
CREATE OR REFRESH STREAMING TABLE silver.fact_coffee_sales
  ( CONSTRAINT valid_quantity EXPECT(quantity_sold > 0) ON VIOLATION DROP ROW) AS
SELECT
  *
FROM
  STREAM read_files('/Volumes/${catalog}/bronze/raw/fact_coffee_sales/', format => 'parquet');