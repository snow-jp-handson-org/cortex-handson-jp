-- ============================================================================
-- Part 4: Cortex Search サービス KNOWLEDGE_SEARCH の作成と検索
-- ============================================================================
-- part4_cortex_search.ipynb が動作しなかったときの代替スクリプトです。
-- ノートブックと同じ SQL を上から順に実行すると、同じオブジェクトが作成されます。
-- Snowsight の画面で作るサービスを、同じ設定（検索列・属性・ターゲットラグ・埋め込みモデル）で SQL で作成します。
-- 前提: Part 2 が完了していること（KNOWLEDGE_CHUNKS）
-- 実行方法: Snowsight の Workspaces で開き、上から1文ずつ（または「すべて実行」で）実行してください。

-- ============================================================================
-- 環境設定
-- ============================================================================
-- 使用するロール、ウェアハウス、スキーマを設定
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE GLACIERSTYLE_WH;
USE SCHEMA GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA;

-- ============================================================================
-- チャンクの件数
-- ============================================================================
-- 文書の種類 × 部署 × 公開範囲ごとのチャンク数
SELECT doc_type, department, audience, COUNT(*) AS chunk_count
FROM KNOWLEDGE_CHUNKS
GROUP BY ALL
ORDER BY doc_type;

-- ============================================================================
-- 品質報告と通達のチャンク
-- ============================================================================
-- 品質報告と特例対応の通達のチャンク（本文と、絞り込みに使う属性）
SELECT doc_type, department, audience, doc_date, product_category, product_ids,
       LEFT(chunk_text, 200) AS chunk_text_head
FROM KNOWLEDGE_CHUNKS
WHERE doc_type IN ('品質報告', '通達')
QUALIFY ROW_NUMBER() OVER (PARTITION BY title ORDER BY chunk_id) = 1
ORDER BY doc_date;

-- ============================================================================
-- Cortex Search サービスの作成（4-2 の画面操作の代わり）
-- ============================================================================
-- 検索列: CHUNK_TEXT ／ 属性: 7列 ／ ターゲットラグ: 1 day ／ 埋め込みモデル: snowflake-arctic-embed-l-v2.0
-- 作成に1〜2分かかることがあります。同名のサービスは置き換わる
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
-- ① 条件なし
-- ============================================================================
-- 検索結果（上位から順に、文書の種類・公開範囲・日付・タイトル・本文の先頭）
SELECT
    r.index + 1                            AS result_no,
    r.value:DOC_TYPE::VARCHAR              AS doc_type,
    r.value:AUDIENCE::VARCHAR              AS audience,
    r.value:DOC_DATE::VARCHAR              AS doc_date,
    r.value:TITLE::VARCHAR                 AS title,
    LEFT(r.value:CHUNK_TEXT::VARCHAR, 200) AS chunk_text_head
FROM TABLE(FLATTEN(
    PARSE_JSON(SNOWFLAKE.CORTEX.SEARCH_PREVIEW('KNOWLEDGE_SEARCH', $${
  "query": "返品できますか",
  "columns": ["DOC_TYPE", "TITLE", "AUDIENCE", "DOC_DATE", "CHUNK_TEXT"],
  "limit": 5
}$$)):results
)) r
ORDER BY result_no;

-- ============================================================================
-- ② 社外公開のみ
-- ============================================================================
-- 検索結果（上位から順に、文書の種類・公開範囲・日付・タイトル・本文の先頭）
SELECT
    r.index + 1                            AS result_no,
    r.value:DOC_TYPE::VARCHAR              AS doc_type,
    r.value:AUDIENCE::VARCHAR              AS audience,
    r.value:DOC_DATE::VARCHAR              AS doc_date,
    r.value:TITLE::VARCHAR                 AS title,
    LEFT(r.value:CHUNK_TEXT::VARCHAR, 200) AS chunk_text_head
FROM TABLE(FLATTEN(
    PARSE_JSON(SNOWFLAKE.CORTEX.SEARCH_PREVIEW('KNOWLEDGE_SEARCH', $${
  "query": "返品できますか",
  "columns": ["DOC_TYPE", "TITLE", "AUDIENCE", "DOC_DATE", "CHUNK_TEXT"],
  "filter": {"@eq": {"AUDIENCE": "社外公開"}},
  "limit": 5
}$$)):results
)) r
ORDER BY result_no;

-- ============================================================================
-- ③ カスタマーサポート部・社内限定・通話以外
-- ============================================================================
-- 検索結果（上位から順に、文書の種類・公開範囲・日付・タイトル・本文の先頭）
SELECT
    r.index + 1                            AS result_no,
    r.value:DOC_TYPE::VARCHAR              AS doc_type,
    r.value:AUDIENCE::VARCHAR              AS audience,
    r.value:DOC_DATE::VARCHAR              AS doc_date,
    r.value:TITLE::VARCHAR                 AS title,
    LEFT(r.value:CHUNK_TEXT::VARCHAR, 200) AS chunk_text_head
FROM TABLE(FLATTEN(
    PARSE_JSON(SNOWFLAKE.CORTEX.SEARCH_PREVIEW('KNOWLEDGE_SEARCH', $${
  "query": "返品できますか",
  "columns": ["DOC_TYPE", "TITLE", "AUDIENCE", "DOC_DATE", "CHUNK_TEXT"],
  "filter": {"@and": [
      {"@eq": {"DEPARTMENT": "カスタマーサポート部"}},
      {"@eq": {"AUDIENCE": "社内限定"}},
      {"@not": {"@eq": {"DOC_TYPE": "通話"}}}
  ]},
  "limit": 5
}$$)):results
)) r
ORDER BY result_no;

-- ============================================================================
-- ④ 通話 × 照明 × 10月以降 × ネガティブ
-- ============================================================================
-- 検索結果（上位から順に、文書の種類・公開範囲・日付・タイトル・本文の先頭）
SELECT
    r.index + 1                            AS result_no,
    r.value:DOC_TYPE::VARCHAR              AS doc_type,
    r.value:AUDIENCE::VARCHAR              AS audience,
    r.value:DOC_DATE::VARCHAR              AS doc_date,
    r.value:TITLE::VARCHAR                 AS title,
    LEFT(r.value:CHUNK_TEXT::VARCHAR, 200) AS chunk_text_head
FROM TABLE(FLATTEN(
    PARSE_JSON(SNOWFLAKE.CORTEX.SEARCH_PREVIEW('KNOWLEDGE_SEARCH', $${
  "query": "明かりがちらつく",
  "columns": ["DOC_TYPE", "TITLE", "AUDIENCE", "DOC_DATE", "CHUNK_TEXT"],
  "filter": {"@and": [
      {"@eq": {"DOC_TYPE": "通話"}},
      {"@eq": {"PRODUCT_CATEGORY": "照明"}},
      {"@gte": {"DOC_DATE": "2026-10-01"}},
      {"@eq": {"SENTIMENT": "ネガティブ"}}
  ]},
  "limit": 5
}$$)):results
)) r
ORDER BY result_no;

-- ============================================================================
-- ⑤ 品質報告 × 対象商品
-- ============================================================================
-- 検索結果（上位から順に、文書の種類・公開範囲・日付・タイトル・本文の先頭）
SELECT
    r.index + 1                            AS result_no,
    r.value:DOC_TYPE::VARCHAR              AS doc_type,
    r.value:AUDIENCE::VARCHAR              AS audience,
    r.value:DOC_DATE::VARCHAR              AS doc_date,
    r.value:TITLE::VARCHAR                 AS title,
    LEFT(r.value:CHUNK_TEXT::VARCHAR, 200) AS chunk_text_head
FROM TABLE(FLATTEN(
    PARSE_JSON(SNOWFLAKE.CORTEX.SEARCH_PREVIEW('KNOWLEDGE_SEARCH', $${
  "query": "ちらつきの原因",
  "columns": ["DOC_TYPE", "TITLE", "AUDIENCE", "DOC_DATE", "CHUNK_TEXT"],
  "filter": {"@and": [
      {"@eq": {"DOC_TYPE": "品質報告"}},
      {"@contains": {"PRODUCT_IDS": "PRD-LGT-0001"}}
  ]},
  "limit": 5
}$$)):results
)) r
ORDER BY result_no;
