---
name: "dec handson usecase data"
created: "2026-11-13T08:48:12.295Z"
status: pending
---

# 12/16 Cortex ハンズオン：ユースケース定義とサンプルデータ作成（v2）

## Context

- 検討doc：12/16東京開催。Shimada担当は「データとダッシュボードのイメージ（11/16週）」と「Cortex Search の良さ（属性列でフィルタ）を活かすデータソース・AI\_PARSE\_DOCUMENT の見直し」。AIクレジット $40 以内で完走できること
- 再構成案：題材は EC構造化＋通話＋PDF。Cortex Search は1サービス（統合チャンク＋属性列）
- 現行 `data/`：2024年のデータ。orders 500件、customers 100件、通話 mp3 10件、FAQ／マニュアル PDF
- Snowflake Dashboards（Open Preview）：Workspaces で CoCo が `.dash` を作成し、artifact として共有すると CoWork でタイルに追加質問できる。CoCo Desktop からは Dashboard artifact を公開できない
- Cortex Search のフィルタ演算子：`@eq`、`@contains`（ARRAY）、`@gte`/`@lte`（NUMERIC/DATE/TIMESTAMP）、`@and`/`@or`/`@not`

## ブランチ

- `pri_20261216`（`origin/main` から作成）→ そこから `develop_20261216_kshimada` を派生
- 作業は develop で行い、`pri_20261216` へ PR でマージ。push はユーザー承認後

## 1. ゴールのユースケース（属性フィルタを軸に）

ストーリー：「CS部と品質管理部が、売上の数字とお客様の声・社内文書を一つの場所で突き合わせ、原因と対応方法までたどり着く」

### 統合チャンクテーブル `KNOWLEDGE_CHUNKS` の属性設計

| 属性列                | 型       | 値の例                            | 見せたいこと               |
| ------------------ | ------- | ------------------------------ | -------------------- |
| `doc_type`         | VARCHAR | 通話 / FAQ / マニュアル / 品質報告 / 店舗報告 | 情報源で絞る               |
| `department`       | VARCHAR | カスタマーサポート部 / 品質管理部 / 店舗運営部     | 部署ごとの手順の違い           |
| `audience`         | VARCHAR | 社外公開 / 社内限定                    | 同じ質問でも公開範囲で回答が変わる    |
| `doc_date`         | DATE    | 2026-10-14                     | 期間で絞る（`@gte`/`@lte`） |
| `product_category` | VARCHAR | 照明 / キッチン / …                  | ダッシュボードのフィルタと同じ軸     |
| `product_ids`      | ARRAY   | \["PRD-INT-00012"]             | 特定商品で絞る（`@contains`） |
| `sentiment`        | VARCHAR | ネガティブ / 中立 / ポジティブ（通話のみ）       | ネガティブな声だけ見る          |

### ユースケース

| #       | 場面                      | 問いと属性フィルタ                                                                                                                                             | 価値      |
| ------- | ----------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- | ------- |
| UC1     | Dashboards：CS・品質ダッシュボード | 月別通話件数・カテゴリ推移、ネガティブ率、商品別「問い合わせ × 売上 × 返品率」。`product_category`・期間のダッシュボードフィルタは Search の属性と同じ軸                                                          | 2, 6    |
| UC2（山場） | CoWork でタイルに追加質問        | 「10月からデスクライトの返品が増えたのはなぜ？」→ ①通話を `doc_type=通話 ∧ product_ids∋対象商品 ∧ doc_date≥2026-10-01 ∧ sentiment=ネガティブ` で絞る → ②`doc_type=品質報告` で原因（LEDドライバの不良ロット）を特定 | 3, 5, 6 |
| UC3     | Search 単体で比較（Part3の体験）  | 同じ「返品できますか」を3通りで検索：全件／`audience=社外公開`（FAQ：到着後14日以内）／`department=カスタマーサポート部 ∧ audience=社内限定`（マニュアル：不良品は30日まで、送料は当社負担）。属性で答えが変わることを見せる                  | 3       |
| UC4     | Agent：用途別ツール            | 同じ Search サービスに、フィルタを固定したツールを2つ登録：「お客様向けFAQ」（`audience=社外公開`）と「社内ナレッジ」（全件）。CoWork では利用者のロールによって使えるツールが変わる                                             | 3, 5    |
| UC5     | PDF にしかない数字を構造化         | 店舗の月次報告PDFを AI\_EXTRACT で表にし、「EC vs 店舗」をダッシュボードに表示（時間次第で付録）                                                                                           | 1, 2    |

### 仕込むシグナル（答えが出るデータにする）

- 照明の特定商品（LEDデスクライト）：10月以降に「ちらつき」の通話と返品が急増し、売上が減少。品質報告書（10月・11月）に原因ロットと対応が書かれている
- 11月セール期：配送遅延の通話が最多。FAQ（社外公開）とマニュアル（社内限定）で案内の内容に差がある
- 不満を繰り返す顧客が数名：解約リスク抽出の正解として使う

## 2. 逆算した必要データ

| 種別  | ファイル                                  | 規模     | 内容                                                                        |
| --- | ------------------------------------- | ------ | ------------------------------------------------------------------------- |
| 構造化 | `data/customers.csv`                  | 約300   | 既存の列を踏襲                                                                   |
| 構造化 | `data/products.csv`                   | 約60    | カテゴリL1-L3と価格。属性 `product_category` と揃える                                   |
| 構造化 | `data/orders.csv`                     | 約3,000 | 2026/6〜11。返品は `order_status=returned`                                     |
| 通話  | `data/voice_logs/*.mp3`               | 既存10件  | メタデータの日付を2026年に更新し、音声の内容と矛盾しないか確認                                         |
| 通話  | `data/call_transcripts.csv`           | 約100   | call\_id、日時、customer\_id、product\_id、本文（PIIを含む）                           |
| PDF | `data/faq_document.pdf`               | 改訂     | 社外公開。返品・配送の案内を明記                                                          |
| PDF | `data/operation_manual_w_images.pdf`  | 改訂     | 社内限定。部署別の手順（CS部／物流）を明記                                                    |
| PDF | `data/quality_report_2026{10,11}.pdf` | 2本     | 品質管理部、社内限定、対象商品IDとロット                                                     |
| PDF | `data/store_report_2026{06..11}.pdf`  | 6本     | 店舗運営部。店舗別売上表と所感                                                           |
| 定義  | `data/document_attributes.csv`        | ファイル単位 | 各PDFの doc\_type、department、audience、doc\_date、product\_ids（チャンクに付与する属性の元） |

ハンズオンで使わないファイル（`sns_logs.json`、`web_logs.json`、`ad_creatives.csv`、`ad_images/`、`payments.csv`）は、このブランチで削除します。

## 3. 作成物

- `docs/usecases_20261216.md`：ユースケース、属性設計、CoWork の質問と期待する回答、Search のフィルタ JSON 例、ダッシュボードのタイル構成（SQL案）
- `tools/generate_data.py`：固定シードで CSV と文字起こしを生成
- `tools/generate_pdfs.py`：reportlab（CIDフォント、wordWrap='CJK'）で PDF を生成
- `docs/dashboard_mock.html`：生成データから作る静的なダッシュボードのイメージ（11/16週の案出し用）

## 4. Verification

- 生成スクリプト内で assert：照明カテゴリの10〜11月の返品率が6〜9月の2倍以上、配送遅延の通話が11月に最多、各PDFが属性定義CSVと1対1で対応
- UC3 の3通りの検索で回答が変わるよう、FAQ とマニュアルの文面に差があることを目視で確認
- 既存 mp3 の音声内容（日付やカテゴリへの言及）と新しいメタデータが矛盾しないか確認
- 余力があれば Snowflake 上で、PDF数本の AI\_PARSE\_DOCUMENT と、`SEARCH_PREVIEW` でのフィルタ動作を少量だけ試す（クレジットは最小限）

## Critical Files

- `docs/usecases_20261216.md`：ゴールの定義。データはここから逆算
- `tools/generate_data.py`：シグナルを仕込む中心
- `data/document_attributes.csv`：Search の属性の元データ
- `setup.sql`：新しいファイル構成に合わせたロードは後続タスク（今回は確認のみ）
