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
  DECLARE load_date DATE DEFAULT CURRENT_DATE();
  DECLARE check_name STRING;


  CREATE OR REPLACE EXTERNAL TABLE 
  `gcp-pde-498614.raw.ext_company_facts`
  WITH CONNECTION `gcp-pde-498614.europe-central2.delta_gcs_conn`
  OPTIONS(
    format = "DELTA_LAKE",
    uris = (source_uris)
  );

  CREATE OR REPLACE TEMPORARY TABLE tmp_company_facts AS 
  SELECT DISTINCT CURRENT_TIMESTAMP AS created_at, cik, entityName AS company_name, load_date AS valid_from_date, DATE(9999, 12, 31) AS valid_to_date, True AS is_current FROM `gcp-pde-498614.raw.ext_company_facts`;

  ### PRE-MERGE MONITORING FOR dimCompany 

  
  # TEST 1 Empty source
  SET check_name = 'is_source_empty';

  SET invalid_rows = (
    SELECT IF(COUNT(*) = 0, 1, 0) FROM tmp_company_facts
  );

  
  CALL `raw.insert_monitoring`(
  execution_timestamp,
  'dimCompany',
  check_name,
  invalid_rows,
  'Source table is empty'
  
  );
  
  ASSERT invalid_rows = 0
  AS 'Source table is empty';


  # TEST 2 Empty cik
  SET check_name = 'is_cik_empty';
  
  SET invalid_rows = (
    SELECT COUNT(*) FROM tmp_company_facts 
    WHERE cik IS NULL
  );

  CALL `raw.insert_monitoring`(
  execution_timestamp,
  'dimCompany',
  check_name,
  invalid_rows,
  'cik number is empty'
  );

  ASSERT invalid_rows = 0
  AS 'cik number is empty';


  #Test 3 Duplicate cik
  SET check_name = 'duplicates_occur';

  SET invalid_rows = (
    SELECT COUNT(cik) - COUNT(DISTINCT cik) FROM tmp_company_facts
  );
 
  
  CALL `raw.insert_monitoring`(
  execution_timestamp,
  'dimCompany',
  check_name,
  invalid_rows,
  'duplicated cik in table'
  );

  ASSERT invalid_rows = 0
  AS 'duplicated cik in table';


  SET check_name = 'merge';
  SET invalid_rows = NULL;

  # TRANSACTION
  BEGIN

  BEGIN TRANSACTION;
  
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
      valid_to_date = load_date,
      is_current = False

    WHEN NOT MATCHED AND src.action = 'INSERT' THEN
    INSERT (created_at, cik, company_name, valid_from_date, valid_to_date, is_current)
    VALUES (src.created_at, src.cik, src.company_name, src.valid_from_date, src.valid_to_date, src.is_current);
   

  
    # POST-MERGE MONITORING

    #TEST1 Multiple active versions
    SET check_name = 'multiple_active_versions';

    SET invalid_rows = (
      SELECT COUNT(*) - COUNT(DISTINCT(cik)) FROM raw.dimCompany 
      WHERE is_current = True
    );

    CALL `raw.insert_monitoring`(
    execution_timestamp,
    'dimCompany',
    check_name,
    invalid_rows,
    'Multiple active versions'
    );


    ASSERT invalid_rows = 0
    AS 'Multiple active versions';


    #TEST2 - Invalid validity periods
    SET check_name = 'invalid_validity_periods';

    SET invalid_rows = (
      SELECT COUNT(*) FROM raw.dimCompany 
      WHERE valid_from_date >= valid_to_date
      OR valid_from_date IS NULL
      OR valid_to_date IS NULL
    );


    CALL `raw.insert_monitoring`(
    execution_timestamp,
    'dimCompany',
    check_name,
    invalid_rows,
    'Invalid validity periods'
    );

    
    ASSERT invalid_rows = 0
    AS 'Invalid validity periods';


    #TEST 3 Overlaping validity periods
    SET check_name = 'overlapping_validity_periods';

    SET invalid_rows = (
              SELECT COUNTIF(valid_from_date < previous_valid_to)
              FROM (
                  SELECT valid_from_date,
                      MAX(valid_to_date) OVER (
                          PARTITION BY cik
                          ORDER BY valid_from_date, DWHIdCompany
                          ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                      ) AS previous_valid_to
                  FROM raw.dimCompany
              )
          );
    
    CALL `raw.insert_monitoring`(
    execution_timestamp,
    'dimCompany',
    check_name,
    invalid_rows,
    'Overlapping validity periods'
    );

    
    ASSERT invalid_rows = 0
    AS 'Overlapping validity periods';

    COMMIT TRANSACTION;
  
  EXCEPTION WHEN ERROR THEN
  
    ROLLBACK TRANSACTION;


    CALL `raw.insert_monitoring`(
    execution_timestamp,
    'dimCompany',
    check_name,
    invalid_rows,
    @@error.message
    );

    RAISE;
    
  END;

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
  DECLARE load_date DATE DEFAULT CURRENT_DATE();
  DECLARE check_name STRING;

  
# BIGLAKE TABLE
  CREATE OR REPLACE EXTERNAL TABLE 
  `gcp-pde-498614.raw.ext_company_tickers`
  WITH CONNECTION `gcp-pde-498614.europe-central2.delta_gcs_conn`
  OPTIONS(
    format = "DELTA_LAKE",
    uris = (source_uris)
  );


  CREATE OR REPLACE TEMPORARY TABLE tmp_company_tickers AS
  SELECT DISTINCT CURRENT_TIMESTAMP AS created_at, CAST(cik AS INT64) AS cik, ticker, exchange, load_date AS valid_from_date, DATE(9999,12,31) AS valid_to_date, True AS is_current
  FROM `gcp-pde-498614.raw.ext_company_tickers`;

  ### PRE-MERGE MONITORING FOR dimTicker

  #Test 1 Empty source
  SET check_name = 'is_source_empty';

  SET invalid_rows = (
  SELECT IF(COUNT(*) = 0, 1, 0) AS ivalid_rows FROM tmp_company_tickers
  );

  CALL raw.insert_monitoring(
    execution_timestamp,
    'dimTicker',
    check_name,
    invalid_rows,
    'Source table is empty'
  );

  
  ASSERT invalid_rows = 0 
  AS 'Source table is empty';
  

  #Test 2 Empty CIK 
  SET check_name = 'cik_or_ticker_empty';

  SET invalid_rows = (
    SELECT COUNT(*) FROM tmp_company_tickers 
    WHERE cik IS NULL 
    OR ticker IS NULL  
    OR ticker = ''
  );


  CALL `raw.insert_monitoring`(
  execution_timestamp,
  'dimTicker',
  check_name,
  invalid_rows,
  'either cik number or ticker is empty'
  );

  ASSERT invalid_rows = 0
  AS 'either cik number or ticker is empty';


  #Test 3 Duplicate cik
  SET check_name = 'duplicates_occur';

  SET invalid_rows = (
    SELECT COUNT(*) -
           COUNT(DISTINCT CONCAT(CAST(cik AS STRING), '|', ticker))
    FROM tmp_company_tickers
  );
  

  CALL `raw.insert_monitoring`(
  execution_timestamp,
  'dimTicker',
  check_name,
  invalid_rows,
  'duplicated cik and ticker in table'
  );

  ASSERT invalid_rows = 0
  AS 'duplicated cik in table';


  SET check_name = 'merge';
  SET invalid_rows = NULL;

  #TRANSACTION
  BEGIN

  BEGIN TRANSACTION; 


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
      valid_to_date = load_date,
      is_current = False
    
    
    WHEN NOT MATCHED AND src.action = 'INSERT' THEN 
    INSERT (created_at, cik, ticker, exchange, valid_from_date, valid_to_date, is_current)
    VALUES (src.created_at, src.cik, src.ticker, src.exchange, src.valid_from_date, src.valid_to_date, src.is_current);
    
 

    #POST-MEGE MONITORING FOR dimTicker
    #TEST 1 Multiple active versions
    SET check_name = 'multiple_active_versions';

    SET invalid_rows = (
    SELECT COUNT(*) -
           COUNT(DISTINCT CONCAT(CAST(cik AS STRING), '|', ticker))
    FROM raw.dimTicker
    WHERE is_current = TRUE
    );


    CALL `raw.insert_monitoring`(
    execution_timestamp,
    'dimTicker',
    check_name,
    invalid_rows,
    'Multiple active versions'
    );

    ASSERT invalid_rows = 0
    AS 'Multiple active versions';

    #TEST 2 Invalid validity periods
    SET check_name = 'invalid_validity_periods';

    SET invalid_rows = (
      SELECT COUNT(*) FROM raw.dimTicker
      WHERE valid_from_date >= valid_to_date 
      OR valid_from_date IS NULL
      OR valid_to_date IS NULL
    );
    

    CALL `raw.insert_monitoring`(
    execution_timestamp,
    'dimTicker',
    check_name,
    invalid_rows,
    'Invalid validity periods'
    );


    ASSERT invalid_rows = 0
    AS 'Invalid validity periods';


    # TEST 3 Overlaping validity periods
    SET check_name = 'overlapping_validity_periods';

    SET invalid_rows = (
      SELECT COUNTIF(valid_from_date < previous_valid_to)
      FROM (
        SELECT valid_from_date,
          MAX(valid_to_date) OVER (
            PARTITION BY cik, ticker
            ORDER BY valid_from_date, DWHIdTicker
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
          ) AS previous_valid_to
        FROM raw.dimTicker
      )
    );

    CALL `raw.insert_monitoring`(
    execution_timestamp,
    'dimTicker',
    check_name,
    invalid_rows,
    'Overlapping validity periods'
    );

    ASSERT invalid_rows = 0
    AS 'Overlapping validity periods';

    COMMIT TRANSACTION;

  EXCEPTION WHEN ERROR THEN

    ROLLBACK TRANSACTION;

    CALL `raw.insert_monitoring`(
    execution_timestamp,
    'dimTicker',
    check_name,
    invalid_rows,
    @@error.message
    ); 

    RAISE;

  END;
END;

CALL raw.insert_dimTicker(
  'gs://project-dev-storage/staging/company_tickers/companyTickers_stg_2026-12-16'
);


SELECT * FROM `gcp-pde-498614.raw.dimTicker`;


SELECT ddl FROM `gcp-pde-498614.raw.INFORMATION_SCHEMA.TABLES`
WHERE table_name = 'dimTicker';


############## DIM_FILING

CREATE OR REPLACE TABLE raw.dimFiling (
  DWHIdFiling INT64 GENERATED ALWAYS AS IDENTITY(START WITH 1 INCREMENT BY 1),
  created_at TIMESTAMP,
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
  DECLARE load_date DATE DEFAULT CURRENT_DATE();
  DECLARE check_name STRING;
  
  
  CREATE OR REPLACE EXTERNAL TABLE raw.ext_dimFiling
  WITH CONNECTION `gcp-pde-498614.europe-central2.delta_gcs_conn`
  OPTIONS(
  format = "DELTA_LAKE",
  uris = (source_uris)
  );

  CREATE OR REPLACE TEMPORARY TABLE temp_company_forms AS 
  SELECT DISTINCT CURRENT_TIMESTAMP AS created_at, CAST(cik AS INT64) cik, accessionNumber, form, primaryDocument, isXBRL, isinlineXBRL, CASE WHEN form LIKE '%/A' THEN 1 ELSE 0 END AS is_amendment, load_date AS valid_from_date, DATE(9999,12, 31) AS valid_to_date, True AS is_current
  FROM raw.ext_dimFiling;


  # PRE-MERGE MONITORING 

  #Test 1 empty source
  SET check_name = 'is_source_empty';

  SET invalid_rows = (
    SELECT IF(COUNT(*) = 0, 1 ,0) FROM temp_company_forms
  );

  CALL raw.insert_monitoring(
  execution_timestamp,
  'dimFiling',
  check_name,
  invalid_rows,
  'Source table is empty'
);

  ASSERT invalid_rows = 0
  AS 'Source table is empty';


  #Test2 duplicates business key
  SET check_name = 'business_key_duplicates';

  SET invalid_rows = (
    SELECT COUNT(*) - COUNT(DISTINCT CONCAT(CAST(cik AS STRING), '|', accessionNumber)) FROM temp_company_forms
);

  CALL raw.insert_monitoring(
  execution_timestamp,
  'dimFiling',
  check_name,
  invalid_rows,
  'Business keys duplicates'
);

  ASSERT invalid_rows = 0
  AS 'Business keys duplicates';


  #Test3 accession_number wrong format or null
  SET check_name = 'accessionNumber_wrong_format';

  SET invalid_rows = (
    SELECT COUNT(*) FROM temp_company_forms
    WHERE cik IS NULL 
    OR accessionNumber IS NULL 
    OR NOT REGEXP_CONTAINS(accessionNumber, r'^[0-9]{10}-[0-9]{2}-[0-9]{6}$')
  );

  CALL raw.insert_monitoring(
  execution_timestamp,
  'dimFiling',
  check_name,
  invalid_rows,
  'accessionNumber is either null or wrong format'
);

  ASSERT invalid_rows = 0
  AS 'accessionNumber is either null or wrong format';

  SET check_name = 'merge';
  SET invalid_rows = NULL;

  #TRANSACTION

  BEGIN
  BEGIN TRANSACTION;
  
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
    SELECT tgt.created_at, tgt.cik, tgt.accession_number, tgt.form_type, tgt.primary_document, tgt.is_xbrl, tgt.is_inlinexbrl, tgt.is_amendment, tgt.valid_from_date, tgt.valid_to_date, tgt.is_current, tgt.cik AS merge_key, 'DELETE' AS action
    FROM raw.dimFiling tgt
    LEFT JOIN temp_company_forms src ON (src.cik = tgt.cik AND src.accessionNumber = tgt.accession_number)
    WHERE src.cik IS NULL AND tgt.is_current = TRUE

    ) src ON tgt.cik = src.merge_key AND tgt.accession_number = src.accessionNumber AND tgt.is_current = True

    WHEN MATCHED AND src.action IN ('UPDATE','DELETE') THEN
    UPDATE SET
      is_current = False,
      valid_to_date = load_date


    WHEN NOT MATCHED AND src.action = 'INSERT'
    THEN INSERT (created_at, cik, accession_number, form_type, primary_document, is_xbrl, is_inlinexbrl, is_amendment, valid_from_date, valid_to_date, is_current)
    VALUES (src.created_at, src.cik, src.accessionNumber, src.form, src.primaryDocument, src.isXBRL, src.isinlineXBRL, src.is_amendment, src.valid_from_date, src.valid_to_date, src.is_current);

    # POST-MERGE MONITORING

    #TEST 1 Multiple active versions
    SET check_name = 'multiple_active_versions';

    SET invalid_rows = (
      SELECT COUNT(*) - COUNT(DISTINCT(CONCAT(CAST(cik AS STRING),'|',accession_number))) FROM raw.dimFiling
      WHERE is_current = True
    );

    CALL raw.insert_monitoring(
    execution_timestamp,
    'dimFiling',
    check_name,
    invalid_rows,
    'Multiple active versions'
    );

    ASSERT invalid_rows = 0
    AS 'Multiple active versions';


    #TEST 2 Invalid validity periods
    SET check_name = 'invalid_validity_periods';

    SET invalid_rows = (
      SELECT COUNT(*) FROM raw.dimFiling
      WHERE valid_from_date >= valid_to_date
      OR valid_from_date IS NULL
      OR valid_to_date IS NULL 
    );


    CALL raw.insert_monitoring(
    execution_timestamp,
    'dimFiling',
    check_name,
    invalid_rows,
    'Invalid validity periods'
    );

    ASSERT invalid_rows = 0
    AS 'Invalid validity periods';


    #TEST 3 Overlaping validity periods
    SET check_name = 'overlapping_validity_periods';

    SET invalid_rows = (
    SELECT COUNTIF(valid_from_date < previous_valid_to)
    FROM (
      SELECT valid_from_date,
        MAX(valid_to_date) OVER (
          PARTITION BY cik, accession_number
          ORDER BY valid_from_date, DWHIdFiling
          ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ) AS previous_valid_to
      FROM raw.dimFiling
        )
    );

    CALL raw.insert_monitoring(
    execution_timestamp,
    'dimFiling',
    check_name,
    invalid_rows,
    'Overlapping validity periods'
    );

    ASSERT invalid_rows = 0
    AS 'Overlapping validity periods';
    
    COMMIT TRANSACTION;
  
  EXCEPTION WHEN ERROR THEN

    ROLLBACK TRANSACTION;

    CALL raw.insert_monitoring(
    execution_timestamp,
    'dimFiling',
    check_name,
    invalid_rows,
    @@error.message
    ); 

    RAISE;

  END;
END;  



CALL raw.insert_dimFiling('gs://project-dev-storage/silver/company_forms/2026-12-16');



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
);



CREATE OR REPLACE PROCEDURE raw.insert_dimFinancial_metric(
  source_link STRING
)
BEGIN
DECLARE source_uris ARRAY<STRING> DEFAULT [source_link];
DECLARE execution_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
DECLARE invalid_rows INT64;
DECLARE load_date DATE DEFAULT CURRENT_DATE();
DECLARE check_name STRING;


CREATE OR REPLACE EXTERNAL TABLE raw.dimFinancial_metric_ext
WITH CONNECTION `gcp-pde-498614.europe-central2.delta_gcs_conn`
OPTIONS(
  FORMAT = "DELTA_LAKE",
  uris = (source_uris)
);


CREATE OR REPLACE TEMPORARY TABLE temp_dimFinancial_metric AS 
SELECT DISTINCT CURRENT_TIMESTAMP() created_at, 'us-gaap' AS taxonomy,  fact_name, fact_label, fact_description, load_date AS valid_from_date, DATE(9999,12,31) valid_to_date, True is_current
FROM raw.dimFinancial_metric_ext;
 

#PRE-MERGE Monitoring 

#Test 1 empty source
SET check_name = 'is_source_empty';

SET invalid_rows = (
  SELECT IF(COUNT(*) = 0, 1, 0) FROM temp_dimFinancial_metric
);

CALL raw.insert_monitoring(
  execution_timestamp,
  'dimFinancial_metric',
  check_name,
  invalid_rows,
  'Source table is empty'
);


ASSERT invalid_rows = 0
AS 'Source table is empty';


#TEST2 wrong fact_name OR NULL
SET check_name = 'fact_name_wrong_data';

SET invalid_rows = (
  SELECT COUNT(*) FROM temp_dimFinancial_metric 
  WHERE fact_name IS NULL 
  OR TRIM(fact_name) = ''
);


CALL raw.insert_monitoring(
execution_timestamp,
'dimFinancial_metric',
check_name,
invalid_rows,
'fact_name is empty'
);


ASSERT invalid_rows = 0
AS 'fact_name is empty';


#Test 3 business key duplicates
SET check_name = 'duplicates_occur';

SET invalid_rows = (
  SELECT COUNT(*) - COUNT(DISTINCT CONCAT(taxonomy, '|', fact_name)) FROM temp_dimFinancial_metric
);


CALL raw.insert_monitoring(
    execution_timestamp,
    'dimFinancial_metric',
    check_name,
    invalid_rows,
    'Duplicated financial metric business key'
);

ASSERT invalid_rows = 0
AS 'Duplicated financial metric business key';

  SET check_name = 'merge';
  SET invalid_rows = NULL;

  #TRANSACTION
  BEGIN 

  BEGIN TRANSACTION;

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
      valid_to_date = load_date,
      is_current = False

    
    WHEN NOT MATCHED AND src.action = 'INSERT' THEN 
    INSERT (created_at, taxonomy, fact_name, fact_label, fact_description, valid_from_date, valid_to_date, is_current)
    VALUES (src.created_at, src.taxonomy, src.fact_name, src.fact_label, src.fact_description, src.valid_from_date, src.valid_to_date, src.is_current);

    #POST-MERGE MONITORING

    #TEST 1 Multiple active versions
    SET check_name = 'multiple_active_versions';

    SET invalid_rows = (
      SELECT COUNT(*) - COUNT(DISTINCT(CONCAT(taxonomy,'|', fact_name))) FROM raw.dimFinancial_metric
      WHERE is_current = True
    );


    CALL raw.insert_monitoring(
    execution_timestamp,
    'dimFinancial_metric',
    check_name,
    invalid_rows,
    'Multiple active versions'
  );


    ASSERT invalid_rows = 0
    AS 'Multiple active versions';


    #TEST 2 Invalid validity periods
    SET check_name = 'invalid_validity_periods';

    SET invalid_rows = (
      SELECT COUNT(*) FROM raw.dimFinancial_metric
      WHERE valid_from_date >= valid_to_date
      OR valid_from_date IS NULL
      OR valid_to_date IS NULL
    );

      CALL raw.insert_monitoring(
      execution_timestamp,
      'dimFinancial_metric',
      check_name,
      invalid_rows,
      'Invalid validity periods'
    );


    ASSERT invalid_rows = 0
    AS 'Invalid validity periods';


    #TEST 3 Overlapping validity periods
    SET check_name = 'overlapping_validity_periods';

    SET invalid_rows = (
      SELECT COUNTIF(valid_from_date < previous_valid_to)
      FROM (
        SELECT valid_from_date,
          MAX(valid_to_date) OVER (
            PARTITION BY taxonomy, fact_name
            ORDER BY valid_from_date, DWHIdFinancialMetric
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
          ) AS previous_valid_to
        FROM raw.dimFinancial_metric
      )
    );


    CALL raw.insert_monitoring(
    execution_timestamp,
    'dimFinancial_metric',
    check_name,
    invalid_rows,
    'Overlapping validity periods'
    );
    

    ASSERT invalid_rows = 0
    AS 'Overlapping validity periods';

    COMMIT TRANSACTION;

  EXCEPTION WHEN ERROR THEN

    ROLLBACK TRANSACTION;

    CALL raw.insert_monitoring(
    execution_timestamp,
    'dimFinancial_metric',
    check_name,
    invalid_rows,
    @@error.message
    );
  
    RAISE;
    
  END;

END;


CALL raw.insert_dimFinancial_metric('gs://project-dev-storage/silver/company_facts/2026-11-01');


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
  DECLARE execution_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
  DECLARE invalid_rows INT64;
  DECLARE check_name STRING;
   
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

  # MONITORING 

  #Test 1 Empty source
  SET check_name = 'is_source_empty';

  SET invalid_rows = (
    SELECT IF(COUNT(*)= 0, 1,0) FROM tmp_dimUnit
  );

  CALL raw.insert_monitoring(
  execution_timestamp,
  'dimUnit',
  check_name,
  invalid_rows,
  'Source table is empty'
);


  ASSERT invalid_rows = 0
  AS 'Source table is empty';

  # Test 2 empty unit_name
  SET check_name = 'unit_name_empty';

  SET invalid_rows = (
    SELECT COUNT(*) FROM tmp_dimUnit WHERE unit_name IS NULL or unit_name = ''
  );

  CALL raw.insert_monitoring(
  execution_timestamp,
  'dimUnit',
  check_name,
  invalid_rows,
  'unit_name is empty'
);


  ASSERT invalid_rows = 0
  AS 'unit_name is empty';
  
  SET check_name = 'merge';
  SET invalid_rows = NULL;

  # TRANSACTION
  BEGIN
  BEGIN TRANSACTION;

    MERGE INTO raw.dimUnit tgt
    USING tmp_dimUnit src
    ON tgt.unit_name = src.unit_name

    WHEN MATCHED AND
      tgt.unit_category IS DISTINCT FROM src.unit_category
    THEN UPDATE SET
      unit_category = src.unit_category

    WHEN NOT MATCHED THEN
    INSERT (unit_name, unit_category)
    VALUES (src.unit_name, src.unit_category);


    # POST-MERGE TEST 1: SOURCE INTEGRITY

    SET check_name = 'post_merge_unit_integrity';

    SET invalid_rows = (
      SELECT COUNT(*)
      FROM tmp_dimUnit src
      LEFT JOIN raw.dimUnit tgt
        ON src.unit_name = tgt.unit_name
      WHERE tgt.unit_name IS NULL
         OR tgt.unit_category IS DISTINCT FROM src.unit_category
    );

    CALL raw.insert_monitoring(
      execution_timestamp,
      'dimUnit',
      check_name,
      invalid_rows,
      'Missing units or incorrect categories'
    );

    ASSERT invalid_rows = 0
    AS 'Missing units or incorrect categories';


    # POST-MERGE TEST 2: DUPLICATE UNIT_NAME

    SET check_name = 'post_merge_duplicate_units';

    SET invalid_rows = (
      SELECT COUNT(*) - COUNT(DISTINCT unit_name)
      FROM raw.dimUnit
    );

    CALL raw.insert_monitoring(
      execution_timestamp,
      'dimUnit',
      check_name,
      invalid_rows,
      'Duplicate unit_name'
    );

    ASSERT invalid_rows = 0
    AS 'Duplicate unit_name';


    COMMIT TRANSACTION;

  EXCEPTION WHEN ERROR THEN

    ROLLBACK TRANSACTION;

    CALL raw.insert_monitoring(
      execution_timestamp,
      'dimUnit',
      check_name,
      invalid_rows,
      @@error.message
    );

    RAISE;

  END;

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
);


SELECT * FROM raw.dimUnit;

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
  EXTRACT(DAYOFWEEK FROM DataDate) IN (1,7) THEN True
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



CALL raw.insert_dimDate();

SELECT * FROM raw.dimTicker;

### FACT TABLES

# FactFinancialXBRL

# INT64 GENERATED ALWAYS AS IDENTITY(START WITH 1 INCREMENT BY 1),


CREATE OR REPLACE TABLE raw.FactFinancialXBRL (
  DWHIdCompany INT64,
  DWHIdFiling INT64,
  DWHIdFinancialMetric INT64,
  DWHIdUnit INT64,
  DWHIdPeriodStartDate INT64,
  DWHIdPeriodEndDate INT64,
  DWHIdFiledDate INT64,
  period_end_date DATE,
  value NUMERIC(38, 9),
  fiscal_year INT64,
  fiscal_period STRING,
  frame STRING,
  record_hash STRING
)
PARTITION BY DATE_TRUNC(period_end_date, MONTH)
CLUSTER BY DWHIdCompany, DWHIdFinancialMetric;



CREATE OR REPLACE PROCEDURE raw.insert_FactFinancialXBRL(
  source_link STRING
)
BEGIN


DECLARE source_uris ARRAY<STRING> DEFAULT [source_link];
DECLARE execution_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
DECLARE invalid_rows INT64;
DECLARE check_name STRING;

  
CREATE OR REPLACE EXTERNAL TABLE raw.ext_company_facts
WITH CONNECTION `gcp-pde-498614.europe-central2.delta_gcs_conn`
OPTIONS(
  format = 'DELTA_LAKE',
  #uris = ['gs://project-dev-storage/silver/company_facts/2026-12-16']
  uris = (source_uris)
);

CREATE TEMPORARY TABLE temp_xbrl AS 
  SELECT DISTINCT 
  c.DWHIdCompany,
  f.DWHIdFiling,
  m.DWHIdFinancialMetric,
  u.DWHIdUnit,
  d_start.DWHIdDate AS DWHIdPeriodStartDate,
  d_end.DWHIdDate AS DWHIdPeriodEndDate,
  d_filed.DWHIdDate AS DWHIdFiledDate,
  CAST(s.end AS DATE) AS period_end_date,
  s.val,
  s.fy,
  s.fp,
  s.frame,
  TO_HEX(SHA256(TO_JSON_STRING(STRUCT(
    s.cik,
    m.taxonomy,
    s.fact_name,
    s.unit_name,
    s.accn,
    s.`start`,
    s.`end`
  )))) record_hash
  FROM 
  raw.ext_company_facts s
  INNER JOIN raw.dimCompany c ON s.cik = c.cik AND c.is_current = True
  INNER JOIN raw.dimFiling f ON s.cik = f.cik AND s.accn = f.accession_number AND f.is_current = True
  INNER JOIN raw.dimFinancial_metric m ON s.fact_name = m.fact_name AND m.taxonomy = 'us-gaap' AND m.is_current = True
  INNER JOIN raw.dimUnit u ON s.unit_name = u.unit_name
  LEFT JOIN raw.dimDate d_start ON CAST(s.start AS DATE) = d_start.DataDate
  INNER JOIN raw.dimDate d_end ON CAST(s.end AS DATE) = d_end.DataDate
  INNER JOIN raw.dimDate d_filed ON CAST(s.filed AS DATE) = d_filed.DataDate
  ;
           
  SET check_name = 'merge';
  SET invalid_rows = NULL;
# TRANSACTION
BEGIN
BEGIN TRANSACTION;

  MERGE INTO raw.FactFinancialXBRL tgt
  USING temp_xbrl src ON tgt.record_hash = src.record_hash
  WHEN MATCHED AND tgt.value IS DISTINCT FROM src.val THEN 
  UPDATE SET 
  value = src.val

  WHEN NOT MATCHED THEN 
  INSERT (
    DWHIdCompany,
    DWHIdFiling,
    DWHIdFinancialMetric,
    DWHIdUnit,
    DWHIdPeriodStartDate,
    DWHIdPeriodEndDate,
    DWHIdFiledDate,
    period_end_date,
    value,
    fiscal_year,
    fiscal_period,
    frame,
    record_hash
    
  )

  VALUES(
    src.DWHIdCompany,
    src.DWHIdFiling,
    src.DWHIdFinancialMetric,
    src.DWHIdUnit,
    src.DWHIdPeriodStartDate,
    src.DWHIdPeriodEndDate,
    src.DWHIdFiledDate,
    src.period_end_date,
    src.val,
    src.fy,
    src.fp,
    src.frame,
    src.record_hash
  );

 
  #POST-MERGE 1 COMPLETNESS AND QUALITY
  SET check_name = 'post_merge_value_integrity';
  
  SET invalid_rows = (
    SELECT COUNT(*)
    FROM temp_xbrl src
    LEFT JOIN raw.FactFinancialXBRL tgt
        ON src.record_hash = tgt.record_hash
    WHERE tgt.record_hash IS NULL
        OR tgt.value IS DISTINCT FROM src.val
  );
  
  CALL raw.insert_monitoring(
    execution_timestamp,
    'FactFinancialXBRL',
    check_name,
    invalid_rows,
    'Missing records or incorrect XBRL values'
  );


  ASSERT invalid_rows = 0
  AS 'Missing records or incorrect XBRL values';
  

  #POST-MERGE 2 DUPLICATES IN HASH_RECORD
  SET check_name = 'post_merge_duplicate_hash';

  SET invalid_rows = (
    SELECT COUNT(record_hash) - COUNT(DISTINCT record_hash)
    FROM raw.FactFinancialXBRL
  );


  CALL raw.insert_monitoring(
    execution_timestamp,
    'FactFinancialXBRL',
    check_name,
    invalid_rows,
    'Duplicate record_hash'
  );


  ASSERT invalid_rows = 0
  AS 'Duplicate record_hash';


  # POST-MERGE 3 LACK OF REQUIRED FIELDS
  SET check_name = 'post_merge_null_validation';

  SET invalid_rows = (
    SELECT COUNT(*)
    FROM raw.FactFinancialXBRL tgt
    LEFT JOIN temp_xbrl src
    ON tgt.record_hash = src.record_hash
    WHERE src.record_hash IS NOT NULL
    AND (
      tgt.DWHIdCompany IS NULL
      OR tgt.DWHIdFiling IS NULL
      OR tgt.DWHIdFinancialMetric IS NULL
      OR tgt.DWHIdUnit IS NULL
      OR tgt.DWHIdPeriodEndDate IS NULL
      OR tgt.DWHIdFiledDate IS NULL
      OR tgt.period_end_date IS NULL
      OR tgt.value IS NULL
      )
  );


  CALL raw.insert_monitoring(
    execution_timestamp,
    'FactFinancialXBRL',
    check_name,
    invalid_rows,
    'Missing required values'
  );


  ASSERT invalid_rows = 0
  AS 'Missing required values';


  COMMIT TRANSACTION;


EXCEPTION WHEN ERROR THEN

  ROLLBACK TRANSACTION;
  

  CALL raw.insert_monitoring(
    execution_timestamp,
    'FactFinancialXBRL',
    check_name,
    invalid_rows,
    @@error.message
  );

  RAISE;
  

END;

END;


#TRUNCATE TABLE raw.FactFinancialXBRL

CALL raw.insert_FactFinancialXBRL(
  'gs://project-dev-storage/silver/company_facts/2026-12-16'
)


SELECT * FROM raw.FactFinancialXBRL


#FACT2

CREATE TABLE IF NOT EXISTS raw.FactDailyStockPrice(
  DWHIdCompany INT64,
  DWHIdTicker INT64,
  DWHIdTradingDate INT64,
  open_price FLOAT64, 
  high_price FLOAT64,
  low_price FLOAT64,
  close_price FLOAT64,
  volume INT64,
  record_hash STRING
  
);

CREATE OR REPLACE PROCEDURE raw.insert_FactDailyStockPrice(
source_link STRING
)

BEGIN

DECLARE source_uris ARRAY<STRING> DEFAULT [source_link];
DECLARE execution_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
DECLARE invalid_rows INT64;
DECLARE check_name STRING;



CREATE OR REPLACE EXTERNAL TABLE raw.ext_alpha_vantage
WITH CONNECTION `gcp-pde-498614.europe-central2.delta_gcs_conn`
OPTIONS(
  format = 'DELTA_LAKE',
  #uris = ['gs://project-dev-storage/silver/alpha_vantage/2026-12-16']
  uris = (source_uris)
);


CREATE TEMPORARY TABLE temp_FactDailyStockPrice AS 
SELECT DISTINCT 
c.DWHIdCompany,
t.DWHIdTicker,
d.DWHIdDate DWHIdTradingDate,
av.open open_price,
av.high high_price,
av.low low_price,
av.close close_price,
av.volume,
TO_HEX(SHA256(TO_JSON_STRING(STRUCT(av.symbol, av.date
)))) record_hash
FROM raw.ext_alpha_vantage av
INNER JOIN raw.dimTicker t ON av.symbol = t.ticker AND t.is_current = True
INNER JOIN raw.dimCompany c ON t.cik = c.cik AND c.is_current = True
LEFT JOIN raw.dimDate d ON av.date = d.DataDate
;


SET check_name = 'merge';
SET invalid_rows = NULL;

BEGIN
BEGIN TRANSACTION;

  MERGE INTO raw.FactDailyStockPrice tgt USING temp_FactDailyStockPrice src
  ON tgt.record_hash = src.record_hash

  WHEN MATCHED AND (
  tgt.open_price IS DISTINCT FROM src.open_price OR
  tgt.high_price IS DISTINCT FROM src.high_price OR 
  tgt.low_price IS DISTINCT FROM src.low_price OR
  tgt.close_price IS DISTINCT FROM src.close_price OR 
  tgt.volume IS DISTINCT FROM src.volume 
  )

  THEN UPDATE SET
  open_price = src.open_price,
  high_price = src.high_price,
  low_price = src.low_price,
  close_price = src.close_price,
  volume = src.volume

  WHEN NOT MATCHED THEN INSERT (
    DWHIdCompany,
    DWHIdTicker,
    DWHIdTradingDate,
    open_price,
    high_price,
    low_price,
    close_price,
    volume,
    record_hash
  )

  VALUES (
    src.DWHIdCompany,
    src.DWHIdTicker,
    src.DWHIdTradingDate,
    src.open_price,
    src.high_price,
    src.low_price,
    src.close_price,
    src.volume,
    src.record_hash
    
  );
  
  # POST-MERGE 1 COMPLETENESS AND QUALITY

SET check_name = 'post_merge_value_integrity';

SET invalid_rows = (
    SELECT COUNT(*)
    FROM temp_FactDailyStockPrice src
    LEFT JOIN raw.FactDailyStockPrice tgt
        ON src.record_hash = tgt.record_hash
    WHERE tgt.record_hash IS NULL
       OR tgt.open_price IS DISTINCT FROM src.open_price
       OR tgt.high_price IS DISTINCT FROM src.high_price
       OR tgt.low_price IS DISTINCT FROM src.low_price
       OR tgt.close_price IS DISTINCT FROM src.close_price
       OR tgt.volume IS DISTINCT FROM src.volume
);

CALL raw.insert_monitoring(
    execution_timestamp,
    'FactDailyStockPrice',
    check_name,
    invalid_rows,
    'Missing records or incorrect values'
);

ASSERT invalid_rows = 0
AS 'Missing records or incorrect values';


# POST-MERGE 2 DUPLICATES IN RECORD_HASH

SET check_name = 'post_merge_duplicate_hash';

SET invalid_rows = (
    SELECT COUNT(*) - COUNT(DISTINCT record_hash)
    FROM raw.FactDailyStockPrice
);

CALL raw.insert_monitoring(
    execution_timestamp,
    'FactDailyStockPrice',
    check_name,
    invalid_rows,
    'Duplicate or NULL record_hash'
);

ASSERT invalid_rows = 0
AS 'Duplicate or NULL record_hash';


# POST-MERGE 3 LACK OF REQUIRED FIELDS

SET check_name = 'post_merge_null_validation';

SET invalid_rows = (
    SELECT COUNT(*)
    FROM raw.FactDailyStockPrice tgt
    LEFT JOIN temp_FactDailyStockPrice src
        ON tgt.record_hash = src.record_hash
    WHERE src.record_hash IS NOT NULL
      AND (
          tgt.DWHIdCompany IS NULL
          OR tgt.DWHIdTicker IS NULL
          OR tgt.DWHIdTradingDate IS NULL
          OR tgt.open_price IS NULL
          OR tgt.high_price IS NULL
          OR tgt.low_price IS NULL
          OR tgt.close_price IS NULL
          OR tgt.volume IS NULL
      )
);

CALL raw.insert_monitoring(
    execution_timestamp,
    'FactDailyStockPrice',
    check_name,
    invalid_rows,
    'Missing required values'
);

ASSERT invalid_rows = 0
AS 'Missing required values';
  
COMMIT TRANSACTION;

EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;

  CALL raw.insert_monitoring(
        execution_timestamp,
        'FactDailyStockPrice',
        check_name,
        invalid_rows,
        @@error.message
    );

    RAISE;
  

END   
END;  




#FACT3 FactSECFiling

#'gs://project-dev-storage/silver/company_forms/2026-12-16'


CREATE TABLE raw.FactSecFiling(
  DWHIdCompany INT64,
  DWHIdFiling INT64,
  DWHIdFilingDate INT64,
  DWHIdReportDate INT64,
  FilingCount INT64,
  record_hash STRING
);



CREATE OR REPLACE PROCEDURE raw.insert_FactSecFiling(
  source_link STRING
)
BEGIN

DECLARE source_uris ARRAY<STRING> DEFAULT [source_link];
DECLARE execution_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
DECLARE invalid_rows INT64;
DECLARE check_name STRING;


# EXTERNAL TABLE

CREATE OR REPLACE EXTERNAL TABLE raw.ext_company_forms
WITH CONNECTION `gcp-pde-498614.europe-central2.delta_gcs_conn`
OPTIONS(
  format = 'DELTA_LAKE',
  uris = (source_uris)
);


# TEMPORARY TABLE

CREATE OR REPLACE TEMPORARY TABLE temp_forms AS
SELECT DISTINCT
  c.DWHIdCompany,
  f.DWHIdFiling,
  d_filing.DWHIdDate AS DWHIdFilingDate,
  d_report.DWHIdDate AS DWHIdReportDate,
  1 AS FilingCount,
  TO_HEX(SHA256(TO_JSON_STRING(STRUCT(
    cf.cik,
    cf.accessionNumber
  )))) AS record_hash

FROM raw.ext_company_forms cf

INNER JOIN raw.dimCompany c
  ON CAST(cf.cik AS INT64) = c.cik
  AND c.is_current = TRUE

INNER JOIN raw.dimFiling f
  ON CAST(cf.cik AS INT64) = f.cik
  AND cf.accessionNumber = f.accession_number
  AND f.is_current = TRUE

LEFT JOIN raw.dimDate d_filing
  ON CAST(cf.filingDate AS DATE) = d_filing.DataDate

LEFT JOIN raw.dimDate d_report
  ON SAFE_CAST(cf.reportDate AS DATE) = d_report.DataDate;


SET check_name = 'merge';
SET invalid_rows = NULL;


# TRANSACTION

BEGIN
BEGIN TRANSACTION;


MERGE INTO raw.FactSecFiling tgt
USING temp_forms src
ON tgt.record_hash = src.record_hash

WHEN MATCHED AND (
  tgt.DWHIdFilingDate IS DISTINCT FROM src.DWHIdFilingDate
  OR tgt.DWHIdReportDate IS DISTINCT FROM src.DWHIdReportDate
  OR tgt.FilingCount IS DISTINCT FROM src.FilingCount
)
THEN UPDATE SET
  DWHIdFilingDate = src.DWHIdFilingDate,
  DWHIdReportDate = src.DWHIdReportDate,
  FilingCount = src.FilingCount

WHEN NOT MATCHED THEN
INSERT (
  DWHIdCompany,
  DWHIdFiling,
  DWHIdFilingDate,
  DWHIdReportDate,
  FilingCount,
  record_hash
)
VALUES (
  src.DWHIdCompany,
  src.DWHIdFiling,
  src.DWHIdFilingDate,
  src.DWHIdReportDate,
  src.FilingCount,
  src.record_hash
);


# POST-MERGE 1 COMPLETENESS AND QUALITY

SET check_name = 'post_merge_value_integrity';

SET invalid_rows = (
  SELECT COUNT(*)
  FROM temp_forms src
  LEFT JOIN raw.FactSecFiling tgt
    ON src.record_hash = tgt.record_hash
  WHERE tgt.record_hash IS NULL
    OR tgt.DWHIdFilingDate IS DISTINCT FROM src.DWHIdFilingDate
    OR tgt.DWHIdReportDate IS DISTINCT FROM src.DWHIdReportDate
    OR tgt.FilingCount IS DISTINCT FROM src.FilingCount
);

CALL raw.insert_monitoring(
  execution_timestamp,
  'FactSecFiling',
  check_name,
  invalid_rows,
  'Missing records or incorrect filing values'
);

ASSERT invalid_rows = 0
AS 'Missing records or incorrect filing values';


# POST-MERGE 2 DUPLICATES IN RECORD_HASH

SET check_name = 'post_merge_duplicate_hash';

SET invalid_rows = (
  SELECT COUNT(*) - COUNT(DISTINCT record_hash)
  FROM raw.FactSecFiling
);

CALL raw.insert_monitoring(
  execution_timestamp,
  'FactSecFiling',
  check_name,
  invalid_rows,
  'Duplicate or NULL record_hash'
);

ASSERT invalid_rows = 0
AS 'Duplicate or NULL record_hash';


# POST-MERGE 3 LACK OF REQUIRED FIELDS

SET check_name = 'post_merge_null_validation';

SET invalid_rows = (
  SELECT COUNT(*)
  FROM raw.FactSecFiling tgt
  LEFT JOIN temp_forms src
    ON tgt.record_hash = src.record_hash
  WHERE src.record_hash IS NOT NULL
    AND (
      tgt.DWHIdCompany IS NULL
      OR tgt.DWHIdFiling IS NULL
      OR tgt.DWHIdFilingDate IS NULL
      OR tgt.FilingCount IS NULL
    )
);

CALL raw.insert_monitoring(
  execution_timestamp,
  'FactSecFiling',
  check_name,
  invalid_rows,
  'Missing required values'
);

ASSERT invalid_rows = 0
AS 'Missing required values';


COMMIT TRANSACTION;

EXCEPTION WHEN ERROR THEN

  ROLLBACK TRANSACTION;

  CALL raw.insert_monitoring(
    execution_timestamp,
    'FactSecFiling',
    check_name,
    invalid_rows,
    @@error.message
  );

  RAISE;

END;

END;






CALL raw.insert_FactSecFiling(
  'gs://project-dev-storage/silver/company_forms/2026-12-16'
)



SELECT * FROM raw.ext_company_forms


SELECT * FROM raw.FactSecFiling WHERE DWHIdFilingDate IS NOT NULL AND DWHIdReportDate IS NOT NULL








