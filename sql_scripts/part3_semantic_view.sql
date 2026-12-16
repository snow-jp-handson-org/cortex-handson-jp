-- ============================================================================
-- Part 3: メタデータ付与 ・ セマンティックビュー CS_QUALITY_SV の作成
-- ============================================================================
-- part3_semantic_view.ipynb が動作しなかったときの代替スクリプトです。
-- ノートブックと同じ SQL を上から順に実行すると、同じオブジェクトが作成されます。
-- Semantic Studio（画面操作）で作る CS_QUALITY_SV を、3-5 のメトリック・同義語の追加まで反映した状態で SQL で作成します。
-- 前提: Part 2 が完了していること（CALL_ANALYSIS ・ DOC_ATTRIBUTES ・ KNOWLEDGE_CHUNKS）
-- 実行方法: Snowsight の Workspaces で開き、上から1文ずつ（または「すべて実行」で）実行してください。

-- ============================================================================
-- 環境設定
-- ============================================================================
-- 使用するロール、ウェアハウス、スキーマを設定
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE GLACIERSTYLE_WH;
USE SCHEMA GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA;

-- ============================================================================
-- CALL_ANALYSIS へのコメント付与
-- ============================================================================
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

-- ============================================================================
-- DOC_ATTRIBUTES へのコメント付与
-- ============================================================================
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

-- ============================================================================
-- KNOWLEDGE_CHUNKS へのコメント付与
-- ============================================================================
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

-- ============================================================================
-- コメントの確認
-- ============================================================================
SELECT table_name, column_name, comment
FROM INFORMATION_SCHEMA.COLUMNS
WHERE table_schema = 'EC_ANALYTICS_SCHEMA'
  AND table_name IN ('CALL_ANALYSIS', 'DOC_ATTRIBUTES', 'KNOWLEDGE_CHUNKS')
ORDER BY table_name, ordinal_position;

-- ============================================================================
-- セマンティックビューの作成（3-2 〜 3-5 の画面操作の代わり）
-- ============================================================================
-- 検証済みクエリ3件・メトリック（売上・注文件数・通話件数・返品率）・同義語を含む
-- Semantic Studio で作った同名のセマンティックビューは置き換わる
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
