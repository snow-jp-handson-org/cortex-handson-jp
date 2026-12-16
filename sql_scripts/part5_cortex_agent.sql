-- ============================================================================
-- Part 5: Cortex Agent CS_QUALITY_AGENT の作成と CoWork への追加
-- ============================================================================
-- part5_cortex_agent_html_app.ipynb が動作しなかったときの代替スクリプトです。
-- ノートブックと同じ SQL を上から順に実行すると、同じオブジェクトが作成されます。
-- Agent Studio（画面操作）で作る Agent を、5-1 〜 5-2 と同じ設定（説明・ツール2つ・手順）で SQL で作成し、5-4 の CoWork への追加まで行います。
-- 5-5 以降（CoWork での会話 ・ トレース ・ HTML レポート）は画面での操作です。
-- 前提: Part 3（CS_QUALITY_SV）と Part 4（KNOWLEDGE_SEARCH）が完了していること
-- 実行方法: Snowsight の Workspaces で開き、上から1文ずつ（または「すべて実行」で）実行してください。

-- ============================================================================
-- 環境設定
-- ============================================================================
-- 使用するロール、ウェアハウス、スキーマを設定
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE GLACIERSTYLE_WH;
USE SCHEMA GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA;

-- ============================================================================
-- Cortex Agent の作成（5-1 〜 5-2 の画面操作の代わり）
-- ============================================================================
-- 同名の Agent は置き換わる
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
