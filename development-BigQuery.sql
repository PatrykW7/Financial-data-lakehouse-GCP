# MONITORING 

CREATE TABLE IF NOT EXISTS `gcp-pde-498614.raw.monitoring`  
(
  execution_timestamp TIMESTAMP,
  table_name STRING,
  check_name STRING,
  status STRING,
  invalid_rows INT64,
  error_message STRING
);


CREATE OR REPLACE PROCEDURE `raw.insert_monitoring`(
  execution_timestamp TIMESTAMP,
  table_name STRING,
  check_name STRING,
  invalid_rows INT64,
  error_message STRING
)


BEGIN

  INSERT INTO `gcp-pde-498614.raw.monitoring`  
  VALUES (
    execution_timestamp,
    table_name,
    check_name,
    IF(invalid_rows = 0, 'PASSED', 'FAILED'),
    invalid_rows,
    IF(invalid_rows = 0, NULL, error_message)
  );

END;



# TABLE CREATE - first dm.dimCompany
CREATE OR REPLACE TABLE raw.dimCompany
(
  DWHIdCompany INT64 GENERATED ALWAYS AS IDENTITY(START WITH 1 INCREMENT BY 1),
  created_at TIMESTAMP,
  cik INT64,
  company_name STRING,
  valid_from_date DATE,
  valid_to_date DATE,
  is_current BOOL
);


############## DIM_COMPANY
CREATE OR REPLACE PROCEDURE raw.insert_dimCompany(
  source_link STRING
)
BEGIN 
  DECLARE source_uris ARRAY<STRING> DEFAULT [source_link];
  DECLARE execution_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
  DECLARE invalid_rows INT64;


  CREATE OR REPLACE EXTERNAL TABLE 
  `gcp-pde-498614.raw.ext_company_facts`
  WITH CONNECTION `gcp-pde-498614.europe-central2.delta_gcs_conn`
  OPTIONS(
    format = "DELTA_LAKE",
    uris = (source_uris)
  );

  CREATE OR REPLACE TEMPORARY TABLE tmp_company_facts AS 
  SELECT DISTINCT CURRENT_TIMESTAMP AS created_at, cik, entityName AS company_name, CURRENT_DATE AS valid_from_date, DATE(9999, 12, 31) AS valid_to_date, True AS is_current FROM `gcp-pde-498614.raw.ext_company_facts`;

  ### MONITORING FOR dimCompany 

  # TEST 1 Empty source
  SET invalid_rows = (
    SELECT IF(COUNT(*) = 0, 1, 0) FROM tmp_company_facts
  );

  
  CALL `raw.insert_monitoring`(
  execution_timestamp,
  'dimCompany',
  'is_source_empty',
  invalid_rows,
  'Source table is empty'
  
  );
  
  ASSERT invalid_rows = 0
  AS 'Source table is empty';


  # TEST 2 Empty cik
  SET invalid_rows = (
    SELECT COUNT(*) FROM tmp_company_facts WHERE cik IS NULL
  );

  CALL `raw.insert_monitoring`(
  execution_timestamp,
  'dimCompany',
  'is_cik_empty',
  invalid_rows,
  'cik number is empty'
  );

  ASSERT invalid_rows = 0
  AS 'cik number is empty';


  #Test 3 Duplicate cik
  SET invalid_rows = (
    SELECT COUNT(cik) - COUNT(DISTINCT cik) FROM tmp_company_facts
  );
 
  
  CALL `raw.insert_monitoring`(
  execution_timestamp,
  'dimCompany',
  'duplicates',
  invalid_rows,
  'duplicated cik in table'
  );

  ASSERT invalid_rows = 0
  AS 'duplicated cik in table';


  # UPSERT
  MERGE INTO raw.dimCompany tgt USING (
    
    --- INSERT COMPLETELY NEW ROWS
    SELECT src_null.*, CAST(NULL AS INT64) AS merge_key, 'INSERT' AS action FROM tmp_company_facts src_null
    LEFT JOIN raw.dimCompany tgt ON src_null.cik = tgt.cik AND tgt.is_current = True
    WHERE tgt.cik IS NULL OR 
    tgt.company_name IS DISTINCT FROM src_null.company_name

    UNION ALL

    --- UPDATES RECORDS THAT CHANGED IN SOURCE 
    SELECT src.*, src.cik AS merge_key, 'UPDATE' AS action FROM tmp_company_facts src
    JOIN raw.dimCompany tgt ON src.cik = tgt.cik
    WHERE tgt.is_current = True AND 
    tgt.company_name IS DISTINCT FROM src.company_name

    UNION ALL
    
    --- DELETE
    SELECT tgt.created_at, tgt.cik, tgt.company_name, tgt.valid_from_date, tgt.valid_to_date, 
    tgt.is_current, tgt.cik AS merge_key, 'DELETE' AS action FROM raw.dimCompany tgt
    LEFT JOIN tmp_company_facts src ON tgt.cik = src.cik
    WHERE tgt.is_current = True AND src.cik IS NULL 
    
  ) src

  ON tgt.cik = src.merge_key AND tgt.is_current = True

  WHEN MATCHED AND src.action IN ('UPDATE','DELETE') THEN 
  UPDATE SET 
    valid_to_date = CURRENT_DATE(),
    is_current = False

  WHEN NOT MATCHED AND src.action = 'INSERT' THEN
  INSERT (created_at, cik, company_name, valid_from_date, valid_to_date, is_current)
  VALUES (src.created_at, src.cik, src.company_name, src.valid_from_date, src.valid_to_date, src.is_current);
END;




CALL raw.insert_dimCompany(
  'gs://project-dev-storage/silver/company_facts/2026-11-01'
);



############## DIM_TICKER
SELECT ddl
FROM `gcp-pde-498614.raw.INFORMATION_SCHEMA.TABLES`
WHERE table_name = 'dimCompany';


CREATE OR REPLACE TABLE raw.dimTicker(
  DWHIdTicker INT64 GENERATED ALWAYS AS IDENTITY(START WITH 1 INCREMENT BY 1),
  created_at TIMESTAMP,
  cik INT64,
  ticker STRING,
  exchange STRING,
  valid_from_date DATE,
  valid_to_date DATE,
  is_current BOOL
)
;


CREATE OR REPLACE PROCEDURE raw.insert_dimTicker(
  source_link STRING # "gs://project-dev-storage/staging/company_tickers/companyTickers_stg_2026-10-31"
)
BEGIN
  DECLARE source_uris ARRAY<STRING> DEFAULT [source_link];
  DECLARE execution_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
  DECLARE invalid_rows INT64;
  
# BIGLAKE TABLE
  CREATE OR REPLACE EXTERNAL TABLE 
  `gcp-pde-498614.raw.ext_company_tickers`
  WITH CONNECTION `gcp-pde-498614.europe-central2.delta_gcs_conn`
  OPTIONS(
    format = "DELTA_LAKE",
    uris = (source_uris)
  );


  CREATE OR REPLACE TEMPORARY TABLE tmp_company_tickers AS
  SELECT DISTINCT CURRENT_TIMESTAMP AS created_at, CAST(cik AS INT64) AS cik, ticker, exchange, CURRENT_DATE() AS valid_from_date, DATE(9999,12,31) AS valid_to_date, True AS is_current
  FROM `gcp-pde-498614.raw.ext_company_tickers`;

  ### MONITORING FOR dimTicker

  #Test 1 Empty source
  SET invalid_rows = (
  SELECT IF(COUNT(*) = 0, 1, 0) AS ivalid_rows FROM tmp_company_tickers
  );

  CALL raw.insert_monitoring(
    execution_timestamp,
    'dimTicker',
    'is_source_empty',
    invalid_rows,
    'Source table is empty'
  );

  
  ASSERT invalid_rows = 0 
  AS 'Source table is empty';
  

  #Test 2 Empty CIK 
  SET invalid_rows = (
    SELECT COUNT(*) FROM tmp_company_tickers 
    WHERE cik IS NULL
  );


  CALL `raw.insert_monitoring`(
  execution_timestamp,
  'dimTicker',
  'is_cik_empty',
  invalid_rows,
  'cik number is empty'
  );

  ASSERT invalid_rows = 0
  AS 'cik number is empty';


  #Test 3 Duplicate cik
  SET invalid_rows = (
    SELECT COUNT(cik) - COUNT(DISTINCT cik) FROM tmp_company_facts
  );
  

  CALL `raw.insert_monitoring`(
  execution_timestamp,
  'dimTicker',
  'duplicates',
  invalid_rows,
  'duplicated cik in table'
  );

  ASSERT invalid_rows = 0
  AS 'duplicated cik in table';


  MERGE INTO `gcp-pde-498614.raw.dimTicker` tgt
  USING (
    -- INSERT NEW ROWS
    SELECT src.*, CAST(NULL AS INT64) AS merge_key, 'INSERT' AS action FROM tmp_company_tickers src
    LEFT JOIN `gcp-pde-498614.raw.dimTicker` tgt ON src.cik = tgt.cik AND src.ticker = tgt.ticker AND tgt.is_current = True 
    WHERE tgt.cik IS NULL OR 
    (
    src.exchange IS DISTINCT FROM tgt.exchange
    )

    UNION ALL

    -- UPDATE ROW 
    SELECT src.*, src.cik AS merge_key, 'UPDATE' AS action FROM tmp_company_tickers src
    INNER JOIN `gcp-pde-498614.raw.dimTicker` tgt ON src.cik = tgt.cik AND src.ticker = tgt.ticker
    WHERE tgt.is_current = TRUE
    AND   (
        src.exchange IS DISTINCT FROM tgt.exchange
          )

    UNION ALL

    -- DELETED ROWS
    SELECT tgt.created_at, tgt.cik, tgt.ticker, tgt.exchange, tgt.valid_from_date, tgt.valid_to_date, tgt.is_current, tgt.cik AS merge_key, 'DELETE' AS action
    FROM `gcp-pde-498614.raw.dimTicker` tgt 
    LEFT JOIN tmp_company_tickers src ON tgt.cik = src.cik AND src.ticker = tgt.ticker
    WHERE src.cik IS NULL AND tgt.is_current = True 
    
  ) src

  ON src.merge_key = tgt.cik AND src.ticker = tgt.ticker AND tgt.is_current = True

  WHEN MATCHED AND src.action IN ('UPDATE','DELETE') THEN
  UPDATE SET 
    tgt.valid_to_date = CURRENT_DATE(),
    tgt.is_current = False
  
  
  WHEN NOT MATCHED AND src.action = 'INSERT' THEN 
  INSERT (created_at, cik, ticker, exchange, valid_from_date, valid_to_date, is_current)
  VALUES (src.created_at, src.cik, src.ticker, src.exchange, src.valid_from_date, src.valid_to_date, src.is_current);
  
END;


CALL raw.insert_dimTicker(
  'gs://project-dev-storage/staging/company_tickers/companyTickers_stg_2026-10-31'
);


SELECT * FROM `gcp-pde-498614.raw.dimTicker`


SELECT ddl FROM `gcp-pde-498614.raw.INFORMATION_SCHEMA.TABLES`
WHERE table_name = 'dimTicker'


############## DIM_FILING

CREATE OR REPLACE TABLE raw.dimFiling (
  DWHIdFiling INT64 GENERATED ALWAYS AS IDENTITY(START WITH 1 INCREMENT BY 1),
  cik INT64,
  accession_number STRING,
  form_type STRING,
  primary_document STRING,
  is_xbrl INT64,
  is_inlinexbrl INT64,
  is_amendment INT64,
  valid_from_date DATE,
  valid_to_date DATE,
  is_current BOOL
  
)

CLUSTER BY cik;



CREATE OR REPLACE PROCEDURE raw.insert_dimFiling(
  source_link STRING
)
BEGIN
  DECLARE source_uris ARRAY<STRING> DEFAULT [source_link];
  DECLARE execution_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
  DECLARE invalid_rows INT64;
  
  CREATE OR REPLACE EXTERNAL TABLE raw.ext_dimFiling
  WITH CONNECTION `gcp-pde-498614.europe-central2.delta_gcs_conn`
  OPTIONS(
  format = "DELTA_LAKE",
  uris = (source_uris)
  );

  CREATE OR REPLACE TEMPORARY TABLE temp_company_forms AS 
  SELECT DISTINCT CAST(cik AS INT64) cik, accessionNumber, form, primaryDocument, isXBRL, isinlineXBRL, CASE WHEN form LIKE '%/A' THEN 1 ELSE 0 END AS is_amendment, CURRENT_DATE() AS valid_from_date, DATE(9999,12, 31) AS valid_to_date, True AS is_current
  FROM raw.ext_dimFiling;


  # MONITORING 

  #Test 1 empty source
  SET invalid_rows = (
    SELECT IF(COUNT(*) = 0, 1 ,0) FROM temp_company_forms
  );

  CALL raw.insert_monitoring(
  execution_timestamp,
  'dimFiling',
  'does_periods_overlap',
  invalid_rows,
  'Source table is empty'
);

  ASSERT invalid_rows = 0
  AS 'Source table is empty';



  #Test2 overlaping periods
  SET invalid_rows = (SELECT COUNTIF(cte.previous_valid_to > cte.valid_from_date) 
  FROM (
    SELECT valid_from_date, MAX(valid_to_date) OVER(PARTITION BY cik, accessionNumber ORDER BY valid_from_date ROWS BETWEEN UNBOUNDED      PRECEDING AND 1 PRECEDING) AS previous_valid_to FROM temp_company_forms
  ) cte
);

  CALL raw.insert_monitoring(
  execution_timestamp,
  'dimFiling',
  'does_periods_overlap',
  invalid_rows,
  'Overlaping periods'
);

  ASSERT invalid_rows = 0
  AS 'Overlaping periods';


  #Test3 accession_number wrong format or null
  SET invalid_rows = (
    SELECT COUNT(*) FROM temp_company_forms
    WHERE accessionNumber IS NULL OR NOT REGEXP_CONTAINS(accessionNumber, r'^[0-9]{10}-[0-9]{2}-[0-9]{6}$')
  );

  CALL raw.insert_monitoring(
  execution_timestamp,
  'dimFiling',
  'accessionNumber wrong format',
  invalid_rows,
  'accessionNumber is either null or wrong format'
);

  ASSERT invalid_rows = 0
  AS 'accessionNumber is either null or wrong format';


## MERGE INTO raw.dimFiling
MERGE INTO raw.dimFiling tgt USING (
## INSERT NEW ROWS
SELECT src.*, CAST(NULL AS INT64) AS merge_key, 'INSERT' AS action FROM temp_company_forms src
LEFT JOIN raw.dimFiling tgt ON src.cik = tgt.cik AND src.accessionNumber = tgt.accession_number AND tgt.is_current = True
WHERE tgt.cik IS NULL OR 
(
      src.form IS DISTINCT FROM tgt.form_type OR 
      src.primaryDocument IS DISTINCT FROM tgt.primary_document OR
      src.isXBRL IS DISTINCT FROM tgt.is_xbrl OR 
      src.isInlineXBRL IS DISTINCT FROM tgt.is_inlinexbrl OR
      src.is_amendment IS DISTINCT FROM tgt.is_amendment
    )

UNION ALL

## UPDATE ROWS 
SELECT src.*, src.cik AS merge_key, 'UPDATE' AS action FROM temp_company_forms src
INNER JOIN raw.dimFiling tgt ON src.cik = tgt.cik AND src.accessionNumber = tgt.accession_number
WHERE tgt.is_current = True AND (
      src.accessionNumber IS DISTINCT FROM tgt.accession_number OR 
      src.form IS DISTINCT FROM tgt.form_type OR 
      src.primaryDocument IS DISTINCT FROM tgt.primary_document OR
      src.isXBRL IS DISTINCT FROM tgt.is_xbrl OR 
      src.isInlineXBRL IS DISTINCT FROM tgt.is_inlinexbrl OR
      src.is_amendment IS DISTINCT FROM tgt.is_amendment
    )

UNION ALL

## DELETED ROWS
SELECT tgt.cik, tgt.accession_number, tgt.form_type, tgt.primary_document, tgt.is_xbrl, tgt.is_inlinexbrl, tgt.is_amendment, tgt.valid_from_date, tgt.valid_to_date, tgt.is_current, tgt.cik AS merge_key, 'DELETE' AS action
FROM raw.dimFiling tgt
LEFT JOIN temp_company_forms src ON (src.cik = tgt.cik AND src.accessionNumber = tgt.accession_number)
WHERE src.cik IS NULL AND tgt.is_current = TRUE

) src ON tgt.cik = src.merge_key AND tgt.accession_number = src.accessionNumber AND tgt.is_current = True

WHEN MATCHED AND src.action IN ('UPDATE','DELETE') THEN
UPDATE SET
  tgt.is_current = False,
  tgt.valid_to_date = CURRENT_DATE()


WHEN NOT MATCHED AND src.action = 'INSERT'
THEN INSERT (cik, accession_number, form_type, primary_document, is_xbrl, is_inlinexbrl, is_amendment, valid_from_date, valid_to_date, is_current)
VALUES (src.cik, src.accessionNumber, src.form, src.primaryDocument, src.isXBRL, src.isinlineXBRL, src.is_amendment, src.valid_from_date, src.valid_to_date, src.is_current);


END;  


CALL raw.insert_dimFiling();



############## DIM_FINANCIAL_METRIC
CREATE OR REPLACE TABLE raw.dimFinancial_metric(
  DWHIdFinancialMetric INT64 GENERATED ALWAYS AS IDENTITY(START WITH 1 INCREMENT BY 1),
  created_at TIMESTAMP,
  taxonomy STRING,
  fact_name STRING,
  fact_label STRING,
  fact_description STRING,
  valid_from_date DATE,
  valid_to_date DATE,
  is_current BOOL
)



CREATE OR REPLACE PROCEDURE raw.insert_dimFinancial_metric(
  source_link STRING
)
BEGIN
DECLARE source_uris ARRAY<STRING> DEFAULT [source_link];

CREATE OR REPLACE EXTERNAL TABLE raw.dimFinancial_metric_ext
WITH CONNECTION `gcp-pde-498614.europe-central2.delta_gcs_conn`
OPTIONS(
  FORMAT = "DELTA_LAKE",
  uris = (source_uris)
);


CREATE OR REPLACE TEMPORARY TABLE temp_dimFinancial_metric AS 
SELECT DISTINCT CURRENT_TIMESTAMP() created_at, 'us-gaap' AS taxonomy,  fact_name, fact_label, fact_description, CURRENT_DATE valid_from_date, DATE(9999,12,31) valid_to_date, True is_current
FROM raw.dimFinancial_metric_ext;
 

MERGE INTO raw.dimFinancial_metric tgt
USING (
  -- NEW ROWS
  SELECT src.*, CAST(NULL AS STRING) AS merge_key, 'INSERT' AS action 
  FROM temp_dimFinancial_metric src
  LEFT JOIN raw.dimFinancial_metric tgt ON src.taxonomy = tgt.taxonomy AND src.fact_name = tgt.fact_name AND tgt.is_current = True
  WHERE tgt.fact_name IS NULL OR
  (
    src.fact_label IS DISTINCT FROM tgt.fact_label OR 
    src.fact_description IS DISTINCT FROM tgt.fact_description
  )

  UNION ALL

  SELECT src.*, src.taxonomy AS merge_key, 'UPDATE' AS action FROM temp_dimFinancial_metric src
  JOIN raw.dimFinancial_metric tgt ON src.taxonomy = tgt.taxonomy AND src.fact_name = tgt.fact_name
  WHERE tgt.is_current = True AND 
  (
    src.fact_label IS DISTINCT FROM tgt.fact_label OR 
    src.fact_description IS DISTINCT FROM tgt.fact_description
  )

  UNION ALL

  SELECT tgt.created_at, tgt.taxonomy, tgt.fact_name, tgt.fact_label, tgt.fact_description, tgt.valid_from_date, tgt.valid_to_date, tgt.is_current, tgt.taxonomy AS merge_key, 'DELETE' AS action
  FROM raw.dimFinancial_metric tgt
  LEFT JOIN temp_dimFinancial_metric src ON tgt.taxonomy = src.taxonomy AND tgt.fact_name = src.fact_name
  WHERE src.fact_name IS NULL AND tgt.is_current = True
  

) src ON tgt.taxonomy = src.merge_key AND tgt.fact_name = src.fact_name  AND tgt.is_current = True


  WHEN MATCHED AND src.action IN ('UPDATE', 'DELETE') THEN
  UPDATE SET
    tgt.valid_to_date = CURRENT_DATE(),
    tgt.is_current = False

  
  WHEN NOT MATCHED AND src.action = 'INSERT' THEN 
  INSERT (created_at, taxonomy, fact_name, fact_label, fact_description, valid_from_date, valid_to_date, is_current)
  VALUES (src.created_at, src.taxonomy, src.fact_name, src.fact_label, src.fact_description, src.valid_from_date, src.valid_to_date, src.is_current);

END;


CALL raw.insert_dimFinancial_metric();


############## DIM_UNIT
CREATE OR REPLACE TABLE raw.dimUnit (
  DWHIdUnit INT64 GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1),
  unit_name STRING,
  unit_category STRING
)

;

CREATE OR REPLACE PROCEDURE raw.insert_dimUnit(
  source_link STRING
)
BEGIN
  DECLARE source_uris ARRAY<STRING> DEFAULT [source_link];
   
  CREATE OR REPLACE EXTERNAL TABLE raw.dimUnit_ext
  WITH CONNECTION `gcp-pde-498614.europe-central2.delta_gcs_conn`
  OPTIONS(
    format = 'DELTA_LAKE',
    uris = (source_uris)
  );

  CREATE OR REPLACE TEMPORARY TABLE tmp_dimUnit AS 
  SELECT DISTINCT unit_name, CASE
          WHEN unit_name = 'USD' THEN 'Monetary'
          WHEN unit_name = 'USD/shares' THEN 'PerShare'
          WHEN unit_name = 'shares' THEN 'Shares'
          WHEN unit_name = 'pure' THEN 'Dimensionless'
          WHEN unit_name IN ('instrument', 'segment') THEN 'Count'
          ELSE 'Other' END unit_category
          FROM raw.dimUnit_ext;

  TRUNCATE TABLE raw.dimUnit;

  INSERT INTO raw.dimUnit (unit_name, unit_category)
  SELECT unit_name, unit_category FROM tmp_dimUnit;


END;

CALL raw.insert_dimUnit();



############ DIM_DATE
### 


CREATE OR REPLACE TABLE raw.dimDate(
  DWHIdDate INT64,
  DataDate DATE,
  year INT64,
  quarter INT64,
  month INT64,
  day INT64,
  day_of_week INT64,
  is_weekend BOOL
)



SELECT
CAST(FORMAT_DATE('%Y%m%d', DataDate) AS INT64) AS DWHDataDate,
DataDate, 
EXTRACT(YEAR FROM DataDate) year,
EXTRACT(QUARTER FROM DataDate) quarter,
EXTRACT(MONTH FROM DataDate) month,
EXTRACT(DAY FROM DataDate) day,
CASE WHEN
  EXTRACT(DAYOFWEEK FROM DataDate) > 5 THEN True
  ELSE False
  END AS day_of_week
FROM UNNEST (
  GENERATE_DATE_ARRAY(
  DATE '2025-01-01',
  CURRENT_DATE()
  ) 
) DataDate
ORDER BY 1 ASC




CREATE OR REPLACE PROCEDURE raw.insert_dimDate()
BEGIN
TRUNCATE TABLE raw.dimDate;

INSERT INTO raw.dimDate
SELECT
CAST(FORMAT_DATE('%Y%m%d', DataDate) AS INT64) AS DWHDataDate,
DataDate, 
EXTRACT(YEAR FROM DataDate) year,
EXTRACT(QUARTER FROM DataDate) quarter,
EXTRACT(MONTH FROM DataDate) month,
EXTRACT(DAY FROM DataDate) day,
EXTRACT(DAYOFWEEK FROM DataDate) day_of_week,
CASE WHEN
  EXTRACT(DAYOFWEEK FROM DataDate) > 5 THEN True
  ELSE False
  END AS is_weekend
FROM UNNEST (
  GENERATE_DATE_ARRAY(
  DATE '2025-01-01',
  CURRENT_DATE()
  ) 
) DataDate
ORDER BY 1 ASC
;


END;



CALL raw.insert_dimDate()


SELECT * FROM raw.dimDate
ORDER BY 1 ASC









