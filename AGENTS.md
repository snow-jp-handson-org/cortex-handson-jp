# AGENTS.md - GlacierStyle EC Analytics ハンズオン

## プロジェクト概要

GlacierStyle（架空のECサイト）のデータを使った Snowflake Cortex AI ハンズオンコンテンツです。
データの取り込みからAI分析、Cortex Search / Cortex Agent の構築までを5つのノートブックで段階的に体験します。

## 言語に関する注意事項

このプロジェクトは**日本語話者向けのハンズオン**です。以下の点を厳守してください：

- **会話・応答はすべて日本語**で行うこと
- **コード内のコメントは日本語**で記述すること
- **処理ログ・ステータスメッセージは日本語**で出力すること（例: `'【Step 1】環境設定が完了しました'`）
- **エラーメッセージの説明やトラブルシューティングも日本語**で行うこと
- **マークダウンセルの説明文は日本語**で記述すること
- SQL文やPythonコードのキーワード・関数名はそのままで構いませんが、**説明やコメントは日本語**にすること
- **ユーザーへの追加の質問案（提案・選択肢）も日本語**で提示すること

## プロジェクト構成

```
/
├── setup.sql                    # 環境セットアップ（DB/スキーマ/ステージ/Git連携/SiS/Intelligence）
├── part1_data_ingest.ipynb      # データ取り込み（CSV/JSON/PDF/音声）
├── part2_data_process.ipynb     # AI関数によるデータ加工・変換
├── part3_add_metadata.ipynb     # メタデータ自動付与・セマンティックビュー作成
├── part4_cortex_search.ipynb    # Cortex Search サービスの構築
├── part5_cortex_agent.ipynb     # Cortex Agent の構築
├── streamlit_app/               # Streamlit in Snowflake アプリ
├── data/                        # データファイル
├── images/                      # ハンズオン用画像
└── .snowflake/cortex/skills/    # Cortex Code スキル
```

## Snowflake環境

- **データベース**: `GLACIERSTYLE_DB`
- **スキーマ**: `EC_ANALYTICS_SCHEMA`
- **ウェアハウス**: `GLACIERSTYLE_WH`
- **ステージ**: `DATA_STAGE`（データファイル）, `EXTRACTED_IMAGES_STAGE`（抽出画像）

## Semantic Studio でセマンティックビューを作るときの質問

これはハンズオンで、参加者に「セマンティックビューを作るのに必要な情報」を知ってもらうことが目的です。
値が推測できる場合でも省略せず、テーブルを調べる前に、次の4つの質問を必ずこの順番で、
1回の Questions（選択式の質問ツール）にまとめて聞くこと。テキストでの質問に切り替えないこと。
各質問には「何のために使う情報か」を1文で添えること。
選択肢は次のとおりにし（各質問に必ず2つ以上）、（推奨）は指定したものにだけ付ける。これ以外の質問は追加しない。
自由入力が必要なときは、Questions に付く Other（入力欄）を使ってもらう。

1. 対象テーブル（どのテーブルのデータを分析の対象にするか）
   - 注文・顧客・商品・通話分析（FACT_ORDERS, DIM_CUSTOMERS, DIM_PRODUCTS, CALL_ANALYSIS）（推奨）
   - スキーマ内のすべてのテーブル
2. 名前（作成するセマンティックビューの名前）
   - 開いているファイル名に合わせる: CS_QUALITY_SV（推奨）
   - 別の名前を付ける（Other に入力）
3. 作成先（セマンティックビューを作るデータベースとスキーマ）
   - ソーステーブルと同じスキーマ: GLACIERSTYLE_DB.EC_ANALYTICS_SCHEMA（推奨）
   - 別のスキーマを指定する（Other に入力）
4. 検証済みクエリ（「この質問にはこの SQL が正しい」というお手本。回答の精度を上げる）
   - いま貼り付ける（推奨。Other を選び、入力欄に質問と SQL を貼り付ける）
   - あとで追加する

4 で質問と SQL が貼り付けられたら、書き換えずに検証済みクエリとして登録すること。
回答を受け取ったら、追加の質問はせずに作成を始めること。
