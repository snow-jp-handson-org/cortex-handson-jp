-- ============================================================================
-- Part 2: AI 関数によるデータ加工（Silver 層 ・ Gold 層）
-- ============================================================================
-- part2_data_process.ipynb が動作しなかったときの代替スクリプトです。
-- ノートブックと同じ SQL を上から順に実行すると、同じオブジェクトが作成されます。
-- 前提: Part 1 が完了していること（RAW_CALL_TRANSCRIPTS ・ RAW_DOCUMENTS）
-- 実行方法: Snowsight の Workspaces で開き、上から1文ずつ（または「すべて実行」で）実行してください。

-- ============================================================================
-- 環境設定
-- ============================================================================
-- 使用するロール、ウェアハウス、スキーマを設定
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE GLACIERSTYLE_WH;
USE SCHEMA GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA;

-- ============================================================================
-- AI_COMPLETE: 通話から問い合わせ種別を取り出してみよう
-- ============================================================================
--   inquiry_free  : 指示だけ            → AI が自由に表現する（「返品」「配送状況の確認」など）
--   inquiry_choice: JSON スキーマで選択肢を指定 → 指定した中から選ばれ、集計しやすくなる
SELECT
    call_id,
    LEFT(transcript_text, 60) AS transcript_preview,
    TRIM(AI_COMPLETE(
        model => 'openai-gpt-5.4-mini',
        prompt => 'この通話の問い合わせ種別を、短い言葉で1つだけ答えてください。\n\n' || transcript_text,
        model_parameters => {'temperature': 0}
    )::VARCHAR) AS inquiry_free,
    AI_COMPLETE(
        model => 'openai-gpt-5.4-mini',
        prompt => 'この通話の問い合わせ種別を JSON で答えてください。\n\n' || transcript_text,
        model_parameters => {'temperature': 0},
        response_format => {
            'type': 'json',
            'schema': {
                'type': 'object',
                'properties': {
                    'inquiry_type': {'type': 'string',
                        'enum': ['商品不具合', '配送遅延', '返品・交換', '注文キャンセル', '商品問い合わせ', '支払い', '会員・ポイント', 'その他']}
                },
                'additionalProperties': False,
                'required': ['inquiry_type']
            }
        }
    ):inquiry_type::VARCHAR AS inquiry_choice
FROM RAW_CALL_TRANSCRIPTS
ORDER BY call_id
LIMIT 5;

-- ============================================================================
-- AI_REDACT: 通話の個人情報をマスクしてみよう
-- ============================================================================
SELECT
    call_id,
    LEFT(transcript_text, 120) AS original_text,
    LEFT(AI_REDACT(transcript_text)::VARCHAR, 120) AS masked_text
FROM RAW_CALL_TRANSCRIPTS
ORDER BY call_id
LIMIT 3;

-- ============================================================================
-- 通話の AI 分析と Silver 層への保存
-- ============================================================================
CREATE OR REPLACE TABLE CALL_ANALYSIS AS
WITH extracted AS (
    SELECT
        t.*,
        AI_COMPLETE(
            model => 'openai-gpt-5.4-mini',
            prompt => 'コールセンターの通話内容を分析し、JSON で回答してください。要約は必ず60文字以内にしてください。\n\n' || transcript_text,
            model_parameters => {'temperature': 0},
            response_format => {
                'type': 'json',
                'schema': {
                    'type': 'object',
                    'properties': {
                        'inquiry_type': {'type': 'string', 'description': '問い合わせ種別',
                            'enum': ['商品不具合', '配送遅延', '返品・交換', '注文キャンセル', '商品問い合わせ', '支払い', '会員・ポイント', 'その他']},
                        'product_name': {'type': 'string', 'description': '話題になっている商品名。なければ空文字'},
                        'product_category': {'type': 'string', 'description': '話題になっている商品のカテゴリ。商品の話でなければ「なし」',
                            'enum': ['照明', '家具', '収納', '調理器具', '食器', '文具', 'トラベル', 'ギフト', 'ファッション小物', 'ルームウェア', 'なし']},
                        'sentiment': {'type': 'string', 'description': '顧客の感情',
                            'enum': ['ネガティブ', '中立', 'ポジティブ']},
                        'churn_risk': {'type': 'string', 'description': '顧客が他社に乗り換えたり利用をやめたりする可能性',
                            'enum': ['高', '中', '低']},
                        'summary': {'type': 'string', 'description': '通話内容の要約（60文字以内）'}
                    },
                    'additionalProperties': False,
                    'required': ['inquiry_type', 'product_name', 'product_category', 'sentiment', 'churn_risk', 'summary']
                }
            }
        ) AS r
    FROM RAW_CALL_TRANSCRIPTS t
)
SELECT
    call_id, call_datetime, customer_id, order_id, product_id,
    r:inquiry_type::VARCHAR AS inquiry_type,
    NULLIF(r:product_name::VARCHAR, '') AS product_name,
    NULLIF(r:product_category::VARCHAR, 'なし') AS product_category,
    r:sentiment::VARCHAR AS sentiment,
    r:churn_risk::VARCHAR AS churn_risk,
    -- 指示しても長くなることがあるので、60文字で切りそろえる
    LEFT(r:summary::VARCHAR, 60) AS summary,
    -- AI_REDACT の結果は VARIANT で返るため、文字列に変換して保存
    AI_REDACT(transcript_text)::VARCHAR AS transcript_masked
FROM extracted;

-- 問い合わせ種別ごとの件数を確認
SELECT inquiry_type, COUNT(*) AS call_count
FROM CALL_ANALYSIS
GROUP BY inquiry_type
ORDER BY call_count DESC;

-- ============================================================================
-- 取り出した列とマスク済みの本文を確認（問い合わせ種別ごとに1件）
-- ============================================================================
SELECT
    call_id,
    inquiry_type,
    product_name,
    product_category,
    sentiment,
    churn_risk,
    summary,
    LEFT(transcript_masked, 200) AS transcript_masked_preview
FROM CALL_ANALYSIS
-- 種別ごとに1件。解約リスクが「高」の通話を優先し、次に新しい通話を選ぶ
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY inquiry_type
    ORDER BY churn_risk = '高' DESC, call_datetime DESC
) = 1
ORDER BY inquiry_type;

-- ============================================================================
-- PDF の1ページ目から属性を取り出し、Silver 層へ保存
-- ============================================================================
CREATE OR REPLACE TABLE DOC_ATTRIBUTES AS
WITH extracted AS (
    SELECT
        file_name,
        AI_COMPLETE(
            model => 'openai-gpt-5.4-mini',
            prompt => '社内文書の1ページ目（表紙・文書情報）です。文書の属性を JSON で答えてください。'
                || '公開範囲は、お客様向けの文書（FAQ など）は社外公開、社内の業務用の文書は社内限定とします。\n\n' || page_text,
            model_parameters => {'temperature': 0},
            response_format => {
                'type': 'json',
                'schema': {
                    'type': 'object',
                    'properties': {
                        'title': {'type': 'string', 'description': '文書のタイトル'},
                        'doc_type': {'type': 'string', 'description': '文書の種類',
                            'enum': ['FAQ', 'マニュアル', '品質報告', '通達', '店舗報告']},
                        'department': {'type': 'string', 'description': '作成した部署',
                            'enum': ['カスタマーサポート部', '品質管理部', '店舗運営部']},
                        'audience': {'type': 'string', 'description': '公開範囲。お客様向けの文書は社外公開',
                            'enum': ['社外公開', '社内限定']},
                        'doc_date': {'type': 'string', 'description': '発行日または最終更新日（YYYY-MM-DD）'},
                        'product_category': {'type': 'string', 'description': '対象の商品カテゴリ。特定の商品についての文書でなければ「なし」',
                            'enum': ['照明', '家具', '収納', '調理器具', '食器', '文具', 'トラベル', 'ギフト', 'ファッション小物', 'ルームウェア', 'なし']},
                        'product_ids': {'type': 'array', 'description': '対象の商品ID（例: PRD-LGT-0001）。なければ空の配列',
                            'items': {'type': 'string'}}
                    },
                    'additionalProperties': False,
                    'required': ['title', 'doc_type', 'department', 'audience', 'doc_date', 'product_category', 'product_ids']
                }
            }
        ) AS r
    FROM RAW_DOCUMENTS
    WHERE page_no = 1
)
SELECT
    file_name,
    r:title::VARCHAR AS title,
    r:doc_type::VARCHAR AS doc_type,
    r:department::VARCHAR AS department,
    r:audience::VARCHAR AS audience,
    TRY_TO_DATE(r:doc_date::VARCHAR) AS doc_date,
    -- 商品IDが取れた文書だけに商品カテゴリを付ける
    IFF(ARRAY_SIZE(r:product_ids::ARRAY) > 0, NULLIF(r:product_category::VARCHAR, 'なし'), NULL) AS product_category,
    r:product_ids::ARRAY AS product_ids
FROM extracted;

-- 抽出結果を確認
SELECT file_name, title, doc_type, department, audience, doc_date, product_category, product_ids
FROM DOC_ATTRIBUTES
ORDER BY file_name;

-- ============================================================================
-- 月別の通話件数
-- ============================================================================
SELECT
    TO_CHAR(DATE_TRUNC('month', call_datetime), 'YYYY-MM') AS call_month,
    COUNT(*) AS call_count,
    COUNT_IF(inquiry_type = '商品不具合') AS defect_calls,
    COUNT_IF(inquiry_type = '配送遅延') AS delay_calls,
    COUNT_IF(sentiment = 'ネガティブ') AS negative_calls
FROM CALL_ANALYSIS
GROUP BY call_month
ORDER BY call_month;

-- ============================================================================
-- 「商品不具合」の通話を、商品と入荷ロット別に集計
-- ============================================================================
SELECT
    p.product_name,
    COALESCE(o.lot_no, '（ロット記録なし）') AS lot_no,
    COUNT(*) AS defect_calls,
    COUNT_IF(a.churn_risk = '高') AS high_churn_risk_calls
FROM CALL_ANALYSIS a
JOIN FACT_ORDERS o ON o.order_id = a.order_id
JOIN DIM_PRODUCTS p ON p.product_id = o.product_id
WHERE a.inquiry_type = '商品不具合'
GROUP BY p.product_name, lot_no
ORDER BY defect_calls DESC;

-- ============================================================================
-- 注文データだけで見た、LEDデスクライト 調光式の月別返品率
-- ============================================================================
SELECT
    TO_CHAR(DATE_TRUNC('month', o.order_datetime), 'YYYY-MM') AS order_month,
    COALESCE(o.lot_no, '（ロット記録なし）') AS lot_no,
    COUNT(*) AS order_count,
    ROUND(COUNT_IF(o.order_status = 'returned') / COUNT(*) * 100, 1) AS return_rate_pct
FROM FACT_ORDERS o
WHERE o.product_id = 'PRD-LGT-0001'
GROUP BY order_month, lot_no
ORDER BY order_month, lot_no;

-- ============================================================================
-- 通話と PDF を統合した検索用チャンクテーブル
-- ============================================================================
-- 通話の種類・部署・公開範囲は、コールセンターの通話という出どころで決まる
CREATE OR REPLACE TABLE KNOWLEDGE_CHUNKS AS
-- 通話（1通話 = 1チャンク）
SELECT
    call_id AS chunk_id,
    '【要約】' || summary || '\n' || transcript_masked AS chunk_text,
    inquiry_type || COALESCE(' / ' || product_name, '') AS title,
    '通話' AS doc_type,
    'カスタマーサポート部' AS department,
    '社内限定' AS audience,
    call_datetime::DATE AS doc_date,
    product_category,
    IFF(product_id IS NULL, ARRAY_CONSTRUCT(), ARRAY_CONSTRUCT(product_id)) AS product_ids,
    sentiment
FROM CALL_ANALYSIS
UNION ALL
-- PDF（ページ本文を分割し、文書の属性を付ける）
SELECT
    d.file_name || '-p' || d.page_no || '-' || c.index AS chunk_id,
    c.value::VARCHAR AS chunk_text,
    a.title, a.doc_type, a.department, a.audience, a.doc_date,
    a.product_category, a.product_ids,
    NULL AS sentiment
FROM RAW_DOCUMENTS d
JOIN DOC_ATTRIBUTES a ON a.file_name = d.file_name,
LATERAL FLATTEN(input => SNOWFLAKE.CORTEX.SPLIT_TEXT_RECURSIVE_CHARACTER(d.page_text, 'markdown', 800, 100)) c;

-- 文書の種類と公開範囲ごとのチャンク数を確認
SELECT doc_type, audience, COUNT(*) AS chunk_count
FROM KNOWLEDGE_CHUNKS
GROUP BY doc_type, audience
ORDER BY doc_type;

-- ============================================================================
-- Silver 層と Gold 層のテーブルのレコード数を確認
-- ============================================================================
SELECT 'CALL_ANALYSIS' AS table_name, COUNT(*) AS record_count, '通話の分析結果（98件）' AS description FROM CALL_ANALYSIS
UNION ALL
SELECT 'DOC_ATTRIBUTES', COUNT(*), 'PDF の属性（11件）' FROM DOC_ATTRIBUTES
UNION ALL
SELECT 'KNOWLEDGE_CHUNKS', COUNT(*), '検索用チャンク（200件）' FROM KNOWLEDGE_CHUNKS;

-- ############################################################################
-- 補足：その他の Cortex AI 関数（任意。本編の Part 3 以降には不要）
-- ############################################################################

-- ============================================================================
-- SNS 投稿（JSON）を RAW_SNS_MENTIONS にロード
-- ============================================================================
-- JSON の配列を1件ずつの行として読むファイル形式
CREATE OR REPLACE FILE FORMAT SUP_JSON_FORMAT TYPE = JSON STRIP_OUTER_ARRAY = TRUE;

CREATE OR REPLACE TABLE RAW_SNS_MENTIONS AS
SELECT
    $1:post_id::VARCHAR AS post_id,
    $1:platform::VARCHAR AS platform,
    $1:username::VARCHAR AS username,
    $1:content::VARCHAR AS content,
    $1:posted_at::TIMESTAMP_TZ AS posted_at,
    $1:likes::NUMBER AS likes,
    $1:replies::NUMBER AS replies,
    $1:hashtags AS hashtags
FROM @DATA_STAGE/json/sns_logs.json (FILE_FORMAT => 'SUP_JSON_FORMAT');

-- 件数と期間を確認（265件）
SELECT COUNT(*) AS post_count, MIN(posted_at) AS first_post, MAX(posted_at) AS last_post
FROM RAW_SNS_MENTIONS;

-- ============================================================================
-- AI_SENTIMENT: SNS 投稿の感情を判定してみよう
-- ============================================================================
SELECT
    content,
    AI_SENTIMENT(content):categories[0]:sentiment::VARCHAR AS sentiment
FROM RAW_SNS_MENTIONS
LIMIT 5;

-- ============================================================================
-- AI_CLASSIFY: SNS 投稿を分類してみよう
-- ============================================================================
-- ラベルを書き換えて、分類結果がどう変わるか試してください
SELECT
    content,
    AI_CLASSIFY(content, ['称賛', 'クレーム', '質問', '提案']):labels[0]::VARCHAR AS post_type
FROM RAW_SNS_MENTIONS
LIMIT 5;

-- ============================================================================
-- SNS 投稿の AI 分析
-- ============================================================================
CREATE OR REPLACE TABLE SUP_SNS_ANALYZED AS
SELECT
    post_id,
    platform,
    posted_at,
    likes,
    content,
    AI_SENTIMENT(content):categories[0]:sentiment::VARCHAR AS sentiment,
    AI_CLASSIFY(content, ['称賛', 'クレーム', '質問', '提案']):labels[0]::VARCHAR AS post_type,
    AI_EXTRACT(content, {
        'product_name': '投稿で言及されている商品名',
        'category': '商品カテゴリを次から1つ: インテリア, キッチン, ライフスタイル雑貨, アパレル'
    }):response AS extracted,
    -- 商品名が書かれていない投稿は 'None' という文字列が返るので空にする
    NULLIF(extracted:product_name::VARCHAR, 'None') AS product_name,
    NULLIF(extracted:category::VARCHAR, 'None') AS category
FROM RAW_SNS_MENTIONS;

-- 感情と投稿の種類の組み合わせごとの件数
SELECT sentiment, post_type, COUNT(*) AS post_count
FROM SUP_SNS_ANALYZED
GROUP BY ALL
ORDER BY post_count DESC;

-- ============================================================================
-- AI_FILTER: デスクライトの「ちらつき」投稿を探す
-- ============================================================================
CREATE OR REPLACE TEMP TABLE SUP_SNS_FLICKER AS
SELECT
    posted_at,
    sentiment,
    content,
    -- キーワードで探した場合
    content ILIKE '%ちらつ%' OR content ILIKE '%チカチカ%' AS keyword_match,
    -- AI_FILTER で探した場合
    AI_FILTER(PROMPT(
        'この投稿で、投稿者は自分が買った照明について、ちらつく・明るさが勝手に変わるという症状を報告していますか？ {0}',
        content
    )) AS ai_match
FROM SUP_SNS_ANALYZED
WHERE product_name ILIKE '%デスクライト%';

-- 月別の件数（キーワードでは6件、AI_FILTER では8件）
SELECT
    DATE_TRUNC('month', posted_at)::DATE AS post_month,
    COUNT(*) AS desk_light_posts,
    COUNT_IF(keyword_match) AS keyword_count,
    COUNT_IF(ai_match) AS ai_filter_count
FROM SUP_SNS_FLICKER
GROUP BY 1
ORDER BY 1;

-- ============================================================================
-- AI_FILTER で見つかった投稿の本文（keyword_match が FALSE の投稿に注目）
-- ============================================================================
SELECT posted_at, sentiment, keyword_match, content
FROM SUP_SNS_FLICKER
WHERE ai_match
ORDER BY posted_at;

-- ============================================================================
-- SNS の商品名と商品マスタの名寄せ
-- ============================================================================
CREATE OR REPLACE TABLE SUP_SNS_PRODUCT_MATCH AS
SELECT
    s.post_id,
    s.product_name AS mentioned_name,
    p.product_id,
    p.product_name AS master_name,
    AI_SIMILARITY(s.product_name, p.product_name) AS similarity
FROM SUP_SNS_ANALYZED s
JOIN DIM_PRODUCTS p ON p.category_l1 = s.category
WHERE s.product_name IS NOT NULL
-- 投稿ごとに、いちばん近い商品だけを残す
QUALIFY ROW_NUMBER() OVER (PARTITION BY s.post_id ORDER BY similarity DESC) = 1;

-- 類似度の低いものから確認する
SELECT mentioned_name, master_name, ROUND(similarity, 2) AS similarity, COUNT(*) AS post_count
FROM SUP_SNS_PRODUCT_MATCH
GROUP BY ALL
ORDER BY similarity
LIMIT 10;

-- ============================================================================
-- 広告クリエイティブ（CSV）を RAW_AD_CREATIVES にロード
-- ============================================================================
CREATE OR REPLACE TABLE RAW_AD_CREATIVES (
    creative_id VARCHAR,
    campaign_id VARCHAR,
    creative_name VARCHAR,
    creative_type VARCHAR,
    image_file_path VARCHAR,
    copy_text VARCHAR,
    headline VARCHAR,
    cta_text VARCHAR,
    target_segment VARCHAR,
    platform VARCHAR,
    start_date DATE,
    end_date DATE,
    impressions NUMBER,
    clicks NUMBER,
    conversions NUMBER,
    spend NUMBER(12, 2)
);

COPY INTO RAW_AD_CREATIVES
FROM @DATA_STAGE/csv/ad_creatives.csv
FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"');

SELECT creative_id, creative_name, image_file_path, headline FROM RAW_AD_CREATIVES;

-- ============================================================================
-- AI_COMPLETE: 広告画像を分析してみよう
-- ============================================================================
SELECT
    image_file_path,
    AI_COMPLETE(
        'openai-gpt-5.4-mini',
        'この広告画像の主な色・構図・全体の印象を、{"main_colors": ["色1", "色2"], "composition": "構図", "impression": "印象"} の JSON で答えてください。JSON のみを出力してください。',
        TO_FILE('@DATA_STAGE', 'ad_images/' || image_file_path)
    ) AS visual_analysis
FROM RAW_AD_CREATIVES
LIMIT 3;

-- ============================================================================
-- 広告クリエイティブの AI 分析
-- ============================================================================
CREATE OR REPLACE TABLE SUP_AD_CREATIVE_ANALYSIS AS
SELECT
    c.creative_id,
    c.creative_name,
    c.creative_type,
    c.platform,
    c.target_segment,
    c.headline,
    c.copy_text,
    c.impressions,
    c.clicks,
    c.conversions,
    c.spend,
    ROUND(c.clicks / NULLIF(c.impressions, 0) * 100, 2) AS ctr_pct,
    ROUND(c.conversions / NULLIF(c.clicks, 0) * 100, 2) AS cvr_pct,
    -- 画像の色・構図・印象
    TRY_PARSE_JSON(AI_COMPLETE(
        'openai-gpt-5.4-mini',
        'この広告画像の主な色・構図・全体の印象を、{"main_colors": ["色1", "色2"], "composition": "構図", "impression": "印象"} の JSON で答えてください。JSON のみを出力してください。',
        TO_FILE('@DATA_STAGE', 'ad_images/' || c.image_file_path)
    )) AS visual,
    -- 画像のスタイル
    AI_CLASSIFY(
        TO_FILE('@DATA_STAGE', 'ad_images/' || c.image_file_path),
        ['商品フォーカス', 'ライフスタイル', 'テキスト中心', 'キャンペーン訴求']
    ):labels[0]::VARCHAR AS image_style,
    -- コピーの訴求の種類（決めた選択肢から1つ選ぶので AI_CLASSIFY）
    AI_CLASSIFY(
        c.headline || ' ' || c.copy_text || ' ' || c.cta_text,
        [
            {'label': '品質訴求', 'description': '素材・性能・機能・使い勝手など、商品そのものの良さを伝える'},
            {'label': '価格訴求', 'description': '割引・値下げ・送料無料・クーポンなど、お得さを伝える'},
            {'label': '限定訴求', 'description': '期間・数量・対象者を限って、今すぐの行動を促す'},
            {'label': '感情訴求', 'description': 'ブランドの世界観・雰囲気・贈る喜びなど、気持ちに訴える'}
        ],
        {'task_description': '広告のコピーが、主に何を訴えているかを分類する'}
    ):labels[0]::VARCHAR AS appeal_type
FROM RAW_AD_CREATIVES c;

-- 訴求の種類ごとの平均 CTR・CVR
SELECT
    appeal_type,
    COUNT(*) AS creative_count,
    ROUND(AVG(ctr_pct), 2) AS avg_ctr_pct,
    ROUND(AVG(cvr_pct), 2) AS avg_cvr_pct
FROM SUP_AD_CREATIVE_ANALYSIS
GROUP BY 1
ORDER BY avg_ctr_pct DESC;

-- ============================================================================
-- 広告ごとの分析結果を確認
-- ============================================================================
SELECT
    creative_name,
    image_style,
    appeal_type,
    visual:main_colors AS main_colors,
    visual:impression::VARCHAR AS impression,
    ctr_pct,
    cvr_pct
FROM SUP_AD_CREATIVE_ANALYSIS
ORDER BY ctr_pct DESC;

-- ============================================================================
-- AI_AGG: 不具合の通話をまとめて要約
-- ============================================================================
SELECT
    COUNT(*) AS call_count,
    AI_AGG(
        summary,
        '商品の不具合に関するお客様の声を、症状・お客様の要望・当社の対応の3点で、300文字以内の日本語でまとめてください。'
    ) AS voice_summary
FROM CALL_ANALYSIS
WHERE inquiry_type = '商品不具合';

-- ============================================================================
-- AI_FILTER: 返送料を当社負担と案内した通話を数える
-- ============================================================================
SELECT
    inquiry_type,
    COUNT(*) AS call_count,
    COUNT_IF(AI_FILTER(PROMPT(
        'この通話で、オペレーターは返送料を当社（店側）が負担すると案内していますか？ {0}',
        transcript_masked
    ))) AS matched_count
FROM CALL_ANALYSIS
GROUP BY 1
ORDER BY matched_count DESC;

-- ============================================================================
-- AI_TRANSLATE: 不具合の通話の要約を英訳
-- ============================================================================
SELECT
    call_id,
    summary,
    AI_TRANSLATE(summary, 'ja', 'en') AS summary_en
FROM CALL_ANALYSIS
WHERE inquiry_type = '商品不具合'
ORDER BY call_datetime DESC
LIMIT 3;

-- ============================================================================
-- 組織図のページを LAYOUT モードと AGENTIC モードで読む
-- ============================================================================
-- AI 関数の結果はテーブルに保存し、このあとのセルで使い回す（AI を呼び直さない）
CREATE OR REPLACE TABLE SUP_ORG_CHART AS
SELECT
    'LAYOUT' AS mode,
    AI_PARSE_DOCUMENT(
        FL_FILTER_PAGES(TO_FILE('@DATA_STAGE', 'documents/operation_manual_w_images.pdf'), [{'start': 5, 'end': 6}]),
        {'mode': 'LAYOUT', 'page_split': TRUE}
    ) AS parsed
UNION ALL
SELECT
    'AGENTIC',
    AI_PARSE_DOCUMENT(
        FL_FILTER_PAGES(TO_FILE('@DATA_STAGE', 'documents/operation_manual_w_images.pdf'), [{'start': 5, 'end': 6}]),
        {'mode': 'AGENTIC', 'page_split': TRUE}
    );

-- 本文の先頭と、図の読み取り結果を並べる（LAYOUT モードには図の読み取り結果がない）
SELECT
    mode,
    LEFT(parsed:pages[0]:content::VARCHAR, 80) AS content_head,
    parsed:pages[0]:images[0]:results:image_type::VARCHAR AS image_type,
    parsed:pages[0]:images[0]:results:summary::VARCHAR AS summary,
    ARRAY_SIZE(parsed:pages[0]:images[0]:results:details:components) AS component_count,
    ARRAY_SIZE(parsed:pages[0]:images[0]:results:details:connections) AS connection_count
FROM SUP_ORG_CHART
ORDER BY mode DESC;

-- ============================================================================
-- 組織図の部門とつながりを表にする
-- ============================================================================
WITH diagram AS (
    SELECT parsed:pages[0]:images[0]:results:details AS details
    FROM SUP_ORG_CHART
    WHERE mode = 'AGENTIC'
),
components AS (
    SELECT c.value:id::VARCHAR AS id, c.value:label::VARCHAR AS label
    FROM diagram, LATERAL FLATTEN(input => diagram.details:components) c
),
connections AS (
    SELECT x.value:from::VARCHAR AS from_id, x.value:to::VARCHAR AS to_id
    FROM diagram, LATERAL FLATTEN(input => diagram.details:connections) x
)
SELECT p.label AS parent_department, ch.label AS department
FROM connections e
JOIN components p ON p.id = e.from_id
JOIN components ch ON ch.id = e.to_id
ORDER BY parent_department, department;

-- ============================================================================
-- Snowflake Decision: 通話98件に3つの質問をまとめて聞き、結果を保存する
-- ============================================================================
-- prompt は TO_JSON で渡す。state に判定する文章、questions に質問を書く
CREATE OR REPLACE TABLE SUP_CALL_DECISION AS
SELECT
    call_id,
    inquiry_type,
    churn_risk,
    summary,
    AI_COMPLETE(
        model => 'snowflake-decision',
        prompt => TO_JSON({
            'state': transcript_masked,
            'questions': {
                -- choice: 選択肢から1つ選ぶ（選択肢ごとに説明を書く）
                'owner': {'type': 'choice', 'instructions': 'この問い合わせで、カスタマーサポート部のほかに確認が必要な部署',
                    'criteria': {
                        'cs': 'カスタマーサポート部だけで完了する（お客様都合の返品、注文キャンセル、商品の説明、会員・ポイント）',
                        'quality': '商品の不具合・故障の報告で、品質管理部への共有が必要',
                        'logistics': '配送の遅れ・未着で、物流・フルフィルメント部の確認が必要',
                        'accounting': '支払い・請求・入金のことで、経理の確認が必要'}},
                -- score: 順序のある段階で評価する（低い段階から順に書く）
                'urgency': {'type': 'score', 'instructions': 'この問い合わせへの対応の緊急度',
                    'criteria': [
                        '急ぎではない（商品や会員サービスの質問で、その場の案内で終わる）',
                        '近日中に対応が必要（返品・キャンセル・配送の確認など、数日以内の対応が必要）',
                        '今すぐ対応が必要（不具合が続いて困っている、繰り返しの問い合わせ、強い不満や乗り換えの示唆がある）']},
                -- noul: 命題が正しい確率を出す
                'switching': {'type': 'noul', 'instructions': 'お客様が、他のお店や他社への乗り換えをほのめかしている'}
            }
        }),
        return_error_details => TRUE
    ) AS decision
FROM CALL_ANALYSIS;

-- 答えの形を確認（エラーがなければ error は NULL）
SELECT call_id, inquiry_type, decision:error::VARCHAR AS error, decision:value:answers AS answers
FROM SUP_CALL_DECISION
ORDER BY call_id
LIMIT 3;

-- ============================================================================
-- 担当の確信度で振り分ける（0.4 未満は人の確認）
-- ============================================================================
-- 緊急度は 0 = 急ぎではない、1 = 近日中、2 = 今すぐ
WITH d AS (
    SELECT
        inquiry_type,
        decision:value:answers:owner:choice::VARCHAR AS owner,
        decision:value:answers:owner:confidence::FLOAT AS owner_confidence,
        decision:value:answers:urgency:score::FLOAT AS urgency_score
    FROM SUP_CALL_DECISION
)
SELECT
    IFF(owner_confidence < 0.4, '人の確認', owner) AS route,
    COUNT(*) AS call_count,
    LISTAGG(DISTINCT inquiry_type, ' / ') AS inquiry_types,
    ROUND(AVG(urgency_score), 2) AS avg_urgency
FROM d
GROUP BY route
ORDER BY call_count DESC;

-- ============================================================================
-- 乗り換えの確率が高い通話と、本編の解約リスク
-- ============================================================================
SELECT
    call_id,
    inquiry_type,
    churn_risk,
    ROUND(decision:value:answers:switching:noul::FLOAT, 2) AS p_switching,
    ROUND(decision:value:answers:urgency:score::FLOAT, 2) AS urgency_score,
    summary
FROM SUP_CALL_DECISION
ORDER BY p_switching DESC
LIMIT 5;
