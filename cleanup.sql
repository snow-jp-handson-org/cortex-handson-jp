/*
================================================================================
Snowflake EC Analytics - クリーンアップ（後片付け）スクリプト
================================================================================

【概要】
setup.sql と Part 1〜5（補足パートを含む）で作成したオブジェクトを削除します。
データはすべて削除されます。ハンズオン用のアカウントでだけ実行してください。

【削除するもの】
1. CoWork（SNOWFLAKE_INTELLIGENCE_OBJECT_DEFAULT）からの Agent の登録（Part 5）
2. データベース GLACIERSTYLE_DB と、その中のすべてのオブジェクト
   - テーブル: DIM_* / FACT_ORDERS / RAW_* / CALL_ANALYSIS / DOC_ATTRIBUTES / KNOWLEDGE_CHUNKS / SUP_*
   - ステージ DATA_STAGE、ファイル形式 HANDSON_CSV・HANDSON_JSON など
   - Git リポジトリ GIT_INTEGRATION_FOR_HANDSON（setup で作成）
   - セマンティックビュー CS_QUALITY_SV（Part 3）、Cortex Search KNOWLEDGE_SEARCH（Part 4）
   - Cortex Agent CS_QUALITY_AGENT（Part 5）
3. ウェアハウス GLACIERSTYLE_WH
4. （任意）API 統合 GLACIERSTYLE_HANDSON_GIT（アカウントに1つ。setup で作成）
5. （任意）クロスリージョン推論の設定（setup で ANY_REGION に変更）

【SQL では削除されないもの】画面から削除してください
- CoWork の成果物（Part 5 の HTML レポート「LED デスクライト 品質レポート」）:
  Projects » Artifacts から、作成した本人が削除します
- Workspaces のファイル（App Runtime のアプリのコードなど）: Workspaces から削除します

【残すもの】
- CoWork のオブジェクト SNOWFLAKE_INTELLIGENCE_OBJECT_DEFAULT（アカウントに1つ。ほかの Agent でも使うため）

【実行方法】
このスクリプト全体を選択して実行してください。
削除したデータベースは、データ保持期間（既定は1日）のあいだは UNDROP DATABASE GLACIERSTYLE_DB で戻せます。
================================================================================
*/

-- ============================================================================
-- Step 1: 環境設定
-- ============================================================================
USE ROLE ACCOUNTADMIN;


-- ============================================================================
-- Step 2: CoWork から Agent の登録を外す（Part 5）
-- ============================================================================
-- Part 5 で追加していない場合はエラーになるため、そのときは何もしないで進む
EXECUTE IMMEDIATE $$
BEGIN
    ALTER SNOWFLAKE INTELLIGENCE SNOWFLAKE_INTELLIGENCE_OBJECT_DEFAULT
        DROP AGENT GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA.CS_QUALITY_AGENT;
    RETURN '【Step 2】CoWork から CS_QUALITY_AGENT を外しました';
EXCEPTION
    WHEN OTHER THEN
        RETURN '【Step 2】CoWork に CS_QUALITY_AGENT は登録されていませんでした（スキップ）';
END;
$$;


-- ============================================================================
-- Step 3: データベースとウェアハウスの削除
-- ============================================================================
-- GLACIERSTYLE_DB の中のテーブル・ステージ・Git リポジトリ・セマンティックビュー・
-- Cortex Search・Agent などがまとめて削除されます
DROP DATABASE IF EXISTS GLACIERSTYLE_DB;

DROP WAREHOUSE IF EXISTS GLACIERSTYLE_WH;

SELECT '【Step 3】データベースとウェアハウスの削除が完了しました' AS status;


-- ============================================================================
-- Step 4: （任意）アカウント全体の設定を元に戻す
-- ============================================================================
-- ほかの用途で使っていない場合だけ、行頭の -- を外して実行してください

-- GitHub 連携用の API 統合（setup の Step 4）
-- DROP API INTEGRATION IF EXISTS GLACIERSTYLE_HANDSON_GIT;

-- クロスリージョン推論の設定を解除し、アカウントの既定値に戻す（setup の Step 1）
-- ALTER ACCOUNT UNSET CORTEX_ENABLED_CROSS_REGION;


-- ============================================================================
-- 完了メッセージ
-- ============================================================================
SELECT '
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
クリーンアップが完了しました
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

削除: GLACIERSTYLE_DB（中のオブジェクトすべて）、GLACIERSTYLE_WH
CoWork: CS_QUALITY_AGENT の登録を解除

【画面から削除するもの】
- CoWork の成果物（HTML レポート）: Projects » Artifacts
- Workspaces のファイル（App Runtime のアプリなど）
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
' AS "クリーンアップ完了";
