-- Ingests the product dimension CSV from the bronze volume into a silver
-- streaming table.  Contains product name, category, pricing and
-- availability attributes for every item in the catalogue.
--
-- Data quality demo: Sunny Bay's new POS system also sends product master
-- updates (dim_product_pos_updates). Its first export is broken: the new
-- winter drinks have no product_key. Three expectations show the three
-- behaviours, and gold.dim_product stays unchanged:
--   * target_margin      WARN         keeps the row, counts products whose
--                                     cost is above 40% of the list price
--   * valid_product_key  DROP ROW     removes the broken POS rows
--   * positive_price     FAIL UPDATE  would stop the pipeline (no violations)

CREATE OR REFRESH STREAMING TABLE silver.${prefix}dim_product (
  CONSTRAINT target_margin EXPECT (cost_of_goods_usd <= list_price_usd * 0.4),
  CONSTRAINT valid_product_key EXPECT (product_key IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT positive_price EXPECT (list_price_usd > 0) ON VIOLATION FAIL UPDATE
) AS
SELECT
    *
FROM STREAM read_files(
  '/Volumes/${catalog}/bronze/raw/${prefix}dim_product/',
  format => 'csv'
)
UNION ALL
SELECT
    *
FROM STREAM read_files(
  '/Volumes/${catalog}/bronze/raw/${prefix}dim_product_pos_updates/',
  format => 'csv',
  schemaHints => 'product_key INT'
);
