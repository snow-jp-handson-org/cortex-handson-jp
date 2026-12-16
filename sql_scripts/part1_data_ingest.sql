-- ============================================================================
-- Part 1: データ取り込み（通話音声の文字起こし ・ PDF の解析）
-- ============================================================================
-- part1_data_ingest.ipynb が動作しなかったときの代替スクリプトです。
-- ノートブックと同じ SQL を上から順に実行すると、同じオブジェクトが作成されます。
-- 前提: setup.sql の実行が完了していること
-- 実行方法: Snowsight の Workspaces で開き、上から1文ずつ（または「すべて実行」で）実行してください。

-- ============================================================================
-- 環境設定
-- ============================================================================
-- 使用するロール、ウェアハウス、スキーマを設定
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE GLACIERSTYLE_WH;
USE SCHEMA GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA;

-- ============================================================================
-- setup で付与した列のコメントを確認
-- ============================================================================
-- CoCo はこの説明を手がかりにデータの意味を理解します
SELECT table_name, column_name, data_type, comment
FROM INFORMATION_SCHEMA.COLUMNS
WHERE table_schema = 'EC_ANALYTICS_SCHEMA'
  AND table_name IN ('DIM_PRODUCTS', 'DIM_CUSTOMERS', 'FACT_ORDERS')
ORDER BY table_name, ordinal_position;

-- ============================================================================
-- AI_TRANSCRIBE: 1件だけ文字起こしを試してみよう
-- ============================================================================
-- 結果は JSON で返り、text に文字起こし、audio_duration に音声の長さ（秒）が入ります
SELECT AI_TRANSCRIBE(TO_FILE('@DATA_STAGE', 'voice_logs/CALL-20261004-0034.mp3')) AS transcribe_result;

-- ============================================================================
-- 通話音声98件を文字起こしし、メタデータと結合して RAW_CALL_TRANSCRIPTS に保存
-- ============================================================================
-- 1. meta       : メタデータ JSON を1通話1行で読む
-- 2. transcribed: DIRECTORY(@DATA_STAGE) でステージ上の MP3 を一覧し、AI_TRANSCRIBE で文字起こし
-- 3. 最後の SELECT: ファイル名で結合し、メタデータの列と文字起こしを1行にまとめる
CREATE OR REPLACE TABLE RAW_CALL_TRANSCRIPTS AS
WITH meta AS (
    SELECT $1 AS m
    FROM @DATA_STAGE/voice_logs/voice_logs_metadata.json (FILE_FORMAT => 'HANDSON_JSON')
),
transcribed AS (
    SELECT
        SPLIT_PART(relative_path, '/', -1) AS audio_file,
        AI_TRANSCRIBE(TO_FILE('@DATA_STAGE', relative_path)):text::VARCHAR AS transcript_text
    FROM DIRECTORY(@DATA_STAGE)
    WHERE relative_path ILIKE 'voice_logs/%.mp3'
)
SELECT
    m:call_id::VARCHAR AS call_id,
    m:call_start_time::TIMESTAMP_NTZ AS call_datetime,
    m:customer_id::VARCHAR AS customer_id,
    m:order_id::VARCHAR AS order_id,
    m:product_id::VARCHAR AS product_id,
    m:agent_id::VARCHAR AS agent_id,
    ROUND(m:call_duration_sec::FLOAT)::NUMBER AS call_duration_sec,
    t.transcript_text
FROM meta
JOIN transcribed t ON t.audio_file = m:audio_file::VARCHAR;

-- 結果を確認（注文とつながっている通話を新しい順に5件）
SELECT call_id, call_datetime, product_id, LEFT(transcript_text, 100) AS transcript_preview
FROM RAW_CALL_TRANSCRIPTS
WHERE order_id IS NOT NULL
ORDER BY call_datetime DESC
LIMIT 5;

-- ============================================================================
-- AI_PARSE_DOCUMENT: 品質報告書（1ページ）の解析を試してみよう
-- ============================================================================
-- pages の各要素の content に、ページの本文が Markdown で入ります
SELECT AI_PARSE_DOCUMENT(
    TO_FILE('@DATA_STAGE', 'documents/quality_report_202611.pdf'),
    {'mode': 'LAYOUT', 'page_split': true}
) AS parse_result;

-- ============================================================================
-- PDF 11ファイルをページ単位でテーブルにする
-- ============================================================================
CREATE OR REPLACE TABLE RAW_DOCUMENTS AS
WITH parsed AS (
    SELECT
        SPLIT_PART(relative_path, '/', -1) AS file_name,
        AI_PARSE_DOCUMENT(
            TO_FILE('@DATA_STAGE', relative_path),
            {'mode': 'LAYOUT', 'page_split': true}
        ) AS doc
    FROM DIRECTORY(@DATA_STAGE)
    WHERE relative_path ILIKE '%.pdf'
)
-- pages の配列を FLATTEN で1ページ1行に展開
SELECT
    p.file_name,
    pg.index + 1 AS page_no,
    pg.value:content::VARCHAR AS page_text
FROM parsed p,
LATERAL FLATTEN(input => p.doc:pages) pg;

-- ファイルごとのページ数と、1ページ目の冒頭を確認
SELECT
    file_name,
    COUNT(*) AS page_count,
    LEFT(MAX(IFF(page_no = 1, page_text, NULL)), 60) AS first_page_preview
FROM RAW_DOCUMENTS
GROUP BY file_name
ORDER BY file_name;

-- ============================================================================
-- 各テーブルのレコード数を確認
-- ============================================================================
SELECT 'DIM_PRODUCTS' AS table_name, COUNT(*) AS record_count, '商品マスタ（55件）' AS description FROM DIM_PRODUCTS
UNION ALL
SELECT 'DIM_CUSTOMERS', COUNT(*), '顧客マスタ（300件）' FROM DIM_CUSTOMERS
UNION ALL
SELECT 'FACT_ORDERS', COUNT(*), '注文データ（2,913件）' FROM FACT_ORDERS
UNION ALL
SELECT 'RAW_CALL_TRANSCRIPTS', COUNT(*), '通話の文字起こし（98件）' FROM RAW_CALL_TRANSCRIPTS
UNION ALL
SELECT 'RAW_DOCUMENTS', COUNT(*), 'PDF のページ（99ページ）' FROM RAW_DOCUMENTS;
