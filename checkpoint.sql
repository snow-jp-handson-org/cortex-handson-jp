-- ============================================================================
-- チェックポイント
-- ============================================================================
-- ノートブックが途中で止まった場合や、AI 関数の結果をそろえたい場合に使います。
-- setup.sql の実行後なら、どのアカウントでも講師の準備なしで実行できます。
-- 対象のテーブルは作り直されます（CREATE OR REPLACE）。復元したいパートだけを実行してください。
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE GLACIERSTYLE_WH;
USE SCHEMA GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA;

-- 検証済みの結果（CSV）を GitHub からステージにコピー
ALTER GIT REPOSITORY GIT_INTEGRATION_FOR_HANDSON FETCH;
COPY FILES INTO @DATA_STAGE/checkpoint/
  FROM @GIT_INTEGRATION_FOR_HANDSON/branches/main/data/checkpoint/
  PATTERN = '.*[.]csv';

-- 1行目をヘッダーとして読み飛ばすファイル形式
CREATE OR REPLACE FILE FORMAT HANDSON_CHECKPOINT_CSV
  TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"';

-- ============================================================================
-- Part 1 完了時点（Bronze 層: RAW_CALL_TRANSCRIPTS ・ RAW_DOCUMENTS）
-- ============================================================================
-- DIM_* ・ FACT_ORDERS は setup.sql でロード・コメント付与済みのため復元しない
-- AI 関数の結果は、検証済みの CSV から復元（AI 関数は実行しない）
CREATE OR REPLACE TABLE RAW_CALL_TRANSCRIPTS AS
SELECT $1::VARCHAR AS call_id, $2::TIMESTAMP_NTZ AS call_datetime, $3::VARCHAR AS customer_id,
       $4::VARCHAR AS order_id, $5::VARCHAR AS product_id, $6::VARCHAR AS agent_id,
       $7::NUMBER AS call_duration_sec, $8::VARCHAR AS transcript_text
FROM @DATA_STAGE/checkpoint/raw_call_transcripts.csv (FILE_FORMAT => 'HANDSON_CHECKPOINT_CSV');

CREATE OR REPLACE TABLE RAW_DOCUMENTS AS
SELECT $1::VARCHAR AS file_name, $2::NUMBER AS page_no, $3::VARCHAR AS page_text
FROM @DATA_STAGE/checkpoint/raw_documents.csv (FILE_FORMAT => 'HANDSON_CHECKPOINT_CSV');

SELECT 'DIM_PRODUCTS' AS table_name, COUNT(*) AS record_count, 55 AS expected FROM DIM_PRODUCTS
UNION ALL SELECT 'DIM_CUSTOMERS', COUNT(*), 300 FROM DIM_CUSTOMERS
UNION ALL SELECT 'FACT_ORDERS', COUNT(*), 2913 FROM FACT_ORDERS
UNION ALL SELECT 'RAW_CALL_TRANSCRIPTS', COUNT(*), 98 FROM RAW_CALL_TRANSCRIPTS
UNION ALL SELECT 'RAW_DOCUMENTS', COUNT(*), 99 FROM RAW_DOCUMENTS;

-- ============================================================================
-- Part 2 完了時点（Silver 層: CALL_ANALYSIS ・ DOC_ATTRIBUTES ／ Gold 層: KNOWLEDGE_CHUNKS）
-- ============================================================================
CREATE OR REPLACE TABLE CALL_ANALYSIS AS
SELECT $1::VARCHAR AS call_id, $2::TIMESTAMP_NTZ AS call_datetime, $3::VARCHAR AS customer_id,
       $4::VARCHAR AS order_id, $5::VARCHAR AS product_id,
       $6::VARCHAR AS inquiry_type, $7::VARCHAR AS product_name, $8::VARCHAR AS product_category,
       $9::VARCHAR AS sentiment, $10::VARCHAR AS churn_risk, $11::VARCHAR AS summary,
       $12::VARCHAR AS transcript_masked
FROM @DATA_STAGE/checkpoint/call_analysis.csv (FILE_FORMAT => 'HANDSON_CHECKPOINT_CSV');

CREATE OR REPLACE TABLE DOC_ATTRIBUTES AS
SELECT $1::VARCHAR AS file_name, $2::VARCHAR AS title, $3::VARCHAR AS doc_type,
       $4::VARCHAR AS department, $5::VARCHAR AS audience, $6::DATE AS doc_date,
       $7::VARCHAR AS product_category, PARSE_JSON($8)::ARRAY AS product_ids
FROM @DATA_STAGE/checkpoint/doc_attributes.csv (FILE_FORMAT => 'HANDSON_CHECKPOINT_CSV');

CREATE OR REPLACE TABLE KNOWLEDGE_CHUNKS AS
SELECT $1::VARCHAR AS chunk_id, $2::VARCHAR AS chunk_text, $3::VARCHAR AS title,
       $4::VARCHAR AS doc_type, $5::VARCHAR AS department, $6::VARCHAR AS audience,
       $7::DATE AS doc_date, $8::VARCHAR AS product_category,
       PARSE_JSON($9)::ARRAY AS product_ids, $10::VARCHAR AS sentiment
FROM @DATA_STAGE/checkpoint/knowledge_chunks.csv (FILE_FORMAT => 'HANDSON_CHECKPOINT_CSV');

SELECT 'CALL_ANALYSIS' AS table_name, COUNT(*) AS record_count, 98 AS expected FROM CALL_ANALYSIS
UNION ALL SELECT 'DOC_ATTRIBUTES', COUNT(*), 11 FROM DOC_ATTRIBUTES
UNION ALL SELECT 'KNOWLEDGE_CHUNKS', COUNT(*), 200 FROM KNOWLEDGE_CHUNKS;

-- ============================================================================
-- Part 3 完了時点（テーブル・列コメント ／ Gold 層: セマンティックビュー CS_QUALITY_SV）
-- ============================================================================
-- Part 2 のテーブルにコメントを付け、Part 3 の手順をすべて反映したセマンティックビューを作る
-- （Semantic Studio で作った同名のセマンティックビューは置き換わる）
ALTER TABLE CALL_ANALYSIS SET COMMENT = 'コールセンター通話の分析結果。1行が1通話（98件、2026年6月〜11月）。通話の文字起こしから AI が問い合わせ種別・商品・感情・解約リスク・要約を取り出したもの';
ALTER TABLE CALL_ANALYSIS ALTER
    COLUMN call_id COMMENT '通話ID（例: CALL-20261003-0033）',
    COLUMN call_datetime COMMENT '通話日時（2026年6月〜11月）',
    COLUMN customer_id COMMENT '電話をかけた顧客のID。DIM_CUSTOMERS.customer_id と結合',
    COLUMN order_id COMMENT '問い合わせ対象の注文ID。FACT_ORDERS.order_id と結合。注文とつながらない通話（10件）は NULL',
    COLUMN product_id COMMENT '問い合わせ対象の商品ID。DIM_PRODUCTS.product_id と結合。注文とつながらない通話（10件）は NULL',
    COLUMN inquiry_type COMMENT '問い合わせ種別（商品不具合 / 返品・交換 / 配送遅延 / 注文キャンセル / 支払い / 会員・ポイント / 商品問い合わせ）',
    COLUMN product_name COMMENT '通話の中で話題になった商品名（AI が本文から抽出）',
    COLUMN product_category COMMENT '話題になった商品のカテゴリ。DIM_PRODUCTS.category_l2 と同じ値（照明 / 家具 / 収納 / 調理器具 / 食器 / 文具 / ギフト / トラベル / ルームウェア / ファッション小物）。商品の話題がない通話は NULL',
    COLUMN sentiment COMMENT '顧客の感情（ポジティブ / 中立 / ネガティブ）',
    COLUMN churn_risk COMMENT '解約リスク（高 / 中 / 低）。顧客が今後利用をやめそうかを AI が判定',
    COLUMN summary COMMENT '通話内容の要約（AI が生成）',
    COLUMN transcript_masked COMMENT '通話の文字起こし本文。氏名・電話番号などの個人情報は AI_REDACT でマスク済み';

ALTER TABLE DOC_ATTRIBUTES SET COMMENT = '社内外の PDF 文書の属性。1行が1文書（11件）。PDF の本文から AI が文書の種類・部署・公開範囲・発行日・対象商品を取り出したもの';
ALTER TABLE DOC_ATTRIBUTES ALTER
    COLUMN file_name COMMENT 'PDF のファイル名（例: quality_report_202610.pdf）',
    COLUMN title COMMENT '文書のタイトル',
    COLUMN doc_type COMMENT '文書の種類（FAQ / マニュアル / 通達 / 品質報告 / 店舗報告）',
    COLUMN department COMMENT '発行した部署（カスタマーサポート部 / 品質管理部 / 店舗運営部）',
    COLUMN audience COMMENT '公開範囲（社外公開: お客様にも案内できる / 社内限定: 社員のみ）',
    COLUMN doc_date COMMENT '文書の発行日',
    COLUMN product_category COMMENT '文書が対象とする商品カテゴリ（DIM_PRODUCTS.category_l2 と同じ値）。特定の商品に限らない文書は NULL',
    COLUMN product_ids COMMENT '文書が対象とする商品IDの配列（DIM_PRODUCTS.product_id）。特定の商品に限らない文書は空';

ALTER TABLE KNOWLEDGE_CHUNKS SET COMMENT = '検索用のチャンク。通話（98件）と PDF 文書のページを1つにまとめたもの（200件）。Part 4 の Cortex Search の検索対象で、属性列で絞り込める';
ALTER TABLE KNOWLEDGE_CHUNKS ALTER
    COLUMN chunk_id COMMENT 'チャンクID。通話は通話ID（CALL-...）、PDF は「ファイル名-p ページ番号-連番」',
    COLUMN chunk_text COMMENT '検索対象の本文。通話は要約と個人情報をマスクした文字起こし、PDF はページの本文',
    COLUMN title COMMENT 'チャンクのタイトル。通話は「問い合わせ種別 / 商品名」、PDF は文書のタイトル',
    COLUMN doc_type COMMENT '種類（通話 / FAQ / マニュアル / 通達 / 品質報告 / 店舗報告）',
    COLUMN department COMMENT '担当部署（カスタマーサポート部 / 品質管理部 / 店舗運営部）',
    COLUMN audience COMMENT '公開範囲（社外公開 / 社内限定）',
    COLUMN doc_date COMMENT '日付。通話は通話日、PDF は発行日',
    COLUMN product_category COMMENT '対象の商品カテゴリ（DIM_PRODUCTS.category_l2 と同じ値）。特定の商品に関係しないものは NULL',
    COLUMN product_ids COMMENT '対象の商品IDの配列（DIM_PRODUCTS.product_id）。特定の商品に関係しないものは空',
    COLUMN sentiment COMMENT '顧客の感情（ポジティブ / 中立 / ネガティブ）。通話のみ値が入り、PDF は NULL';

CREATE OR REPLACE SEMANTIC VIEW CS_QUALITY_SV
  TABLES (
    orders AS FACT_ORDERS PRIMARY KEY (order_id) COMMENT = '注文明細。order_status = returned が返品',
    products AS DIM_PRODUCTS PRIMARY KEY (product_id) COMMENT = '商品マスタ',
    customers AS DIM_CUSTOMERS PRIMARY KEY (customer_id) COMMENT = '顧客マスタ',
    calls AS CALL_ANALYSIS PRIMARY KEY (call_id) COMMENT = 'コールセンター通話の分析結果'
  )
  RELATIONSHIPS (
    orders_to_products AS orders (product_id) REFERENCES products,
    orders_to_customers AS orders (customer_id) REFERENCES customers,
    calls_to_customers AS calls (customer_id) REFERENCES customers,
    calls_to_products AS calls (product_id) REFERENCES products
  )
  FACTS (
    orders.total_amount AS total_amount COMMENT = '支払総額（円・税込）',
    orders.is_returned AS IFF(order_status = 'returned', 1, 0) COMMENT = '返品なら1、それ以外は0'
  )
  DIMENSIONS (
    orders.order_month AS DATE_TRUNC('MONTH', order_datetime) COMMENT = '注文月',
    orders.order_status AS order_status COMMENT = '注文ステータス（completed / returned / cancelled）',
    orders.order_channel AS order_channel COMMENT = '販売チャネル（web / app / store）',
    orders.lot_no AS lot_no WITH SYNONYMS = ('ロット', '入荷ロット') COMMENT = '商品の入荷ロット番号（例: LOT-2609-B）',
    products.product_name AS product_name COMMENT = '商品名',
    products.category_l2 AS category_l2 WITH SYNONYMS = ('商品カテゴリ', 'カテゴリ') COMMENT = '中カテゴリ（照明、家具など）',
    customers.membership_tier AS membership_tier WITH SYNONYMS = ('会員ランク') COMMENT = '会員ランク（standard < silver < gold < platinum）',
    calls.call_month AS DATE_TRUNC('MONTH', call_datetime) COMMENT = '通話月',
    calls.inquiry_type AS inquiry_type WITH SYNONYMS = ('問い合わせ種別') COMMENT = '問い合わせ種別（商品不具合、配送遅延など）',
    calls.sentiment AS sentiment COMMENT = '顧客の感情（ポジティブ / 中立 / ネガティブ）',
    calls.churn_risk AS churn_risk WITH SYNONYMS = ('解約リスク', '離反リスク') COMMENT = '解約リスク（高 / 中 / 低）'
  )
  METRICS (
    orders.sales AS SUM(orders.total_amount) WITH SYNONYMS = ('売上') COMMENT = '売上（円・税込）',
    orders.order_count AS COUNT(orders.order_id) WITH SYNONYMS = ('注文件数') COMMENT = '注文件数',
    orders.return_rate AS AVG(orders.is_returned) WITH SYNONYMS = ('返品率') COMMENT = '返品率（返品件数 / 注文件数）',
    calls.call_count AS COUNT(calls.call_id) WITH SYNONYMS = ('通話件数', '問い合わせ件数') COMMENT = '通話件数',
    calls.customer_count AS COUNT(DISTINCT calls.customer_id) COMMENT = '通話した顧客数'
  )
  COMMENT = 'GlacierStyle のカスタマーサポート・品質分析。注文・返品・商品・顧客と、通話の分析結果をまとめて集計する'
  AI_SQL_GENERATION 'データの期間は2026年6月〜11月で、今月は2026年11月として扱う。返品は FACT_ORDERS.order_status = ''returned''。売上は total_amount（税込）を使う。'
  AI_VERIFIED_QUERIES (
    vq_1 AS (
      QUESTION '月別の通話件数と、商品不具合・配送遅延・ネガティブの件数を教えてください'
      SQL 'SELECT TO_CHAR(DATE_TRUNC(''month'', call_datetime), ''YYYY-MM'') AS call_month,
    COUNT(*) AS call_count,
    COUNT_IF(inquiry_type = ''商品不具合'') AS defect_calls,
    COUNT_IF(inquiry_type = ''配送遅延'') AS delay_calls,
    COUNT_IF(sentiment = ''ネガティブ'') AS negative_calls
FROM GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA.CALL_ANALYSIS
GROUP BY call_month
ORDER BY call_month'
    ),
    vq_2 AS (
      QUESTION '商品不具合の通話件数を、商品と入荷ロット別に教えてください'
      SQL 'SELECT p.product_name,
    COALESCE(o.lot_no, ''（ロット記録なし）'') AS lot_no,
    COUNT(*) AS defect_calls,
    COUNT_IF(a.churn_risk = ''高'') AS high_churn_risk_calls
FROM GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA.CALL_ANALYSIS a
JOIN GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA.FACT_ORDERS o ON o.order_id = a.order_id
JOIN GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA.DIM_PRODUCTS p ON p.product_id = o.product_id
WHERE a.inquiry_type = ''商品不具合''
GROUP BY p.product_name, lot_no
ORDER BY defect_calls DESC'
    ),
    vq_3 AS (
      QUESTION 'LEDデスクライト 調光式の月別・ロット別の返品率を教えてください'
      SQL 'SELECT TO_CHAR(DATE_TRUNC(''month'', o.order_datetime), ''YYYY-MM'') AS order_month,
    COALESCE(o.lot_no, ''（ロット記録なし）'') AS lot_no,
    COUNT(*) AS order_count,
    ROUND(COUNT_IF(o.order_status = ''returned'') / COUNT(*) * 100, 1) AS return_rate_pct
FROM GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA.FACT_ORDERS o
WHERE o.product_id = ''PRD-LGT-0001''
GROUP BY order_month, lot_no
ORDER BY order_month, lot_no'
    )
  );

-- 作成したセマンティックビューと、その指標の一覧
SHOW SEMANTIC VIEWS LIKE 'CS_QUALITY_SV';
SHOW SEMANTIC METRICS IN CS_QUALITY_SV;

-- ============================================================================
-- Part 4 完了時点（Gold 層: Cortex Search サービス KNOWLEDGE_SEARCH）
-- ============================================================================
-- Part 4 で画面から作るのと同じサービスを SQL で作る（同名のサービスは置き換わる）
USE SCHEMA GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA;

CREATE OR REPLACE CORTEX SEARCH SERVICE KNOWLEDGE_SEARCH
  ON chunk_text
  ATTRIBUTES doc_type, department, audience, doc_date, product_category, product_ids, sentiment
  WAREHOUSE = GLACIERSTYLE_WH
  TARGET_LAG = '1 day'
  EMBEDDING_MODEL = 'snowflake-arctic-embed-l-v2.0'
AS SELECT chunk_id, chunk_text, title, doc_type, department, audience, doc_date, product_category, product_ids, sentiment
   FROM KNOWLEDGE_CHUNKS;

-- 作成したサービスの状態（indexing_state / serving_state が ACTIVE、source_data_num_rows が 200）
SHOW CORTEX SEARCH SERVICES LIKE 'KNOWLEDGE_SEARCH';

-- ============================================================================
-- Part 5 完了時点（Cortex Agent CS_QUALITY_AGENT）
-- ============================================================================
-- Part 5 で画面から作るのと同じ Agent を SQL で作る（同名の Agent は置き換わる）
USE ROLE ACCOUNTADMIN;
USE SCHEMA GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA;

CREATE OR REPLACE AGENT CS_QUALITY_AGENT
  COMMENT = 'カスタマーサポートと品質管理の担当者向けに、返品・通話の数値と、通話記録・社内文書の内容をまたいで答えるアシスタント'
  PROFILE = '{"display_name": "CS・品質アシスタント"}'
FROM SPECIFICATION $$
models:
  orchestration: auto
instructions:
  orchestration: |
    数値（売上・返品率・通話件数・解約リスク）は CS_Quality_Analyst を使う。
    通話の内容や文書は Knowledge_Search を使い、質問に合わせて属性でフィルタする。
    お客様に案内する内容を聞かれたら AUDIENCE が 社外公開 の文書だけを検索する。社内の手順や特例を聞かれたら AUDIENCE が 社内限定 の文書を検索し、通話記録を除く。
    データの期間は2026年6月〜11月。
  response: |
    日本語の丁寧語で、結論から簡潔に答える。お客様向けの案内と社内の手順は分けて書く。
tools:
  - tool_spec:
      type: cortex_analyst_text_to_sql
      name: CS_Quality_Analyst
      description: "注文・返品・商品・顧客・通話分析の数値を集計する（売上、返品率、通話件数、解約リスク、会員ランク、製造ロットなど）"
  - tool_spec:
      type: cortex_search
      name: Knowledge_Search
      description: "通話記録と文書（FAQ・マニュアル・品質報告・通達・店舗報告）を検索する。絞り込める属性: DOC_TYPE（通話, FAQ, マニュアル, 品質報告, 通達, 店舗報告）, DEPARTMENT（カスタマーサポート部, 品質管理部, 店舗運営部）, AUDIENCE（社外公開, 社内限定）, DOC_DATE（日付）, PRODUCT_CATEGORY（照明, 家具 など）, PRODUCT_IDS（商品IDの配列。例: PRD-LGT-0001 = LED デスクライト。@contains で絞る）, SENTIMENT（ネガティブ, 中立, ポジティブ。通話のみ）"
tool_resources:
  CS_Quality_Analyst:
    semantic_view: GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA.CS_QUALITY_SV
    execution_environment: {type: warehouse, warehouse: GLACIERSTYLE_WH}
  Knowledge_Search:
    search_service: GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA.KNOWLEDGE_SEARCH
    max_results: 5
    title_column: TITLE
    id_column: CHUNK_ID
$$;

-- CoWork のエージェント一覧に表示する
-- （追加済みの場合はエラーになるため、そのときは何もしないで進む）
EXECUTE IMMEDIATE $$
BEGIN
    ALTER SNOWFLAKE INTELLIGENCE SNOWFLAKE_INTELLIGENCE_OBJECT_DEFAULT
        ADD AGENT GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA.CS_QUALITY_AGENT;
    RETURN 'CoWork に CS_QUALITY_AGENT を追加しました';
EXCEPTION
    WHEN OTHER THEN
        RETURN 'CoWork には CS_QUALITY_AGENT が追加済みです（スキップ）: ' || SQLERRM;
END;
$$;

-- 作成した Agent（display_name とツールの設定を確認）
SHOW AGENTS LIKE 'CS_QUALITY_AGENT';
DESCRIBE AGENT CS_QUALITY_AGENT;
