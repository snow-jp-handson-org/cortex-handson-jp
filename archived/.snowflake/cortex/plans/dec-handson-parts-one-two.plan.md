## Context
補足データ整理をコミット `82542b9`、`pri_20261216` にマージ `ec605cb`、両ブランチに push 済み。旧ノートブックには削除した Web ログ・決済への依存が残る。検証用 SQL は `tools/verify/` にある。

## Implementation steps
1. 作業ブランチで現行セットアップとノートブックの入出力を確認し、後半担当が使うテーブル・列を明記する。既存の後半教材は変更せず、必要な改修点を引き継ぐ。
2. セットアップを新データに合わせ、注文・商品・顧客を事前ロードする。削除済みファイルや旧 Streamlit を前半の必須手順から外す。
3. Part1 は DIRECTORY で音声・PDF を確認し、少数の音声を AI_TRANSCRIBE、短い PDF を AI_PARSE_DOCUMENT で処理する。用意済み結果と合流できるようにする。
4. Part2 は通話の分類・感情・商品カテゴリ、PDF 表紙の属性を AI_EXTRACT で列にし、通話のマスキング前後を比較する。検索に渡す本文と要約の両方で、個人情報が残らないか確認する。SNS・広告画像は独立した任意演習にする。
5. AI 処理を飛ばしても後半に進めるチェックポイントと、所要時間・クレジットの測定手順を用意する。

## Verification
新規の検証スキーマでセットアップから順に実行する。補足なしとチェックポイント経由の両方で後半への出力契約を確認し、PDF 属性・通話カテゴリ・マスキング・再実行時の重複を検査する。参加者トライアルでの動作と $40 枠は別途実測し、未確認なら明記する。

## Critical Files
- [setup.sql](setup.sql) — 事前ロードと権限
- [part1_data_ingest.ipynb](part1_data_ingest.ipynb) — 音声・PDF の取り込み
- [part2_data_process.ipynb](part2_data_process.ipynb) — AI 関数と補足演習
- [tools/verify/03_ai_process.sql](tools/verify/03_ai_process.sql) — 検証済み処理の参照元