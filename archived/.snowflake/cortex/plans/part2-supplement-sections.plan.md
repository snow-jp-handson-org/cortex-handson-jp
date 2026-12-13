# Part 2 補足パートの追加

## 方針
- `part2_20261216.ipynb` の「まとめ」の後に `## 補足：その他の Cortex AI 関数` を置く。冒頭で「時間が余った人向け」「本編のテーブルからは参照しないので、飛ばしても Part 3 以降でエラーにならない」「AI クレジットを追加で消費する」と明記する。
- 旧 `part2_data_process.ipynb` の書き方を踏襲する：見出し → 図解（既存画像 `ai_sentiment.png`・`ai_classify.png`・`ai_agg.png`・`ai_complete.png`・`ai_similarity.png`）→ LIMIT 5 で試す → テーブル作成。補足で作るテーブルは `SUP_` を付けて本編と区別する。
- ノートブックはこれまでと同じく生成スクリプト（`/tmp/build_notebooks_20261216.py`）で書き出す。エディタの上書きを避けるため、作業中は Part 2 を閉じておいてもらう。

## 補足の内容
1. **SNS 分析**：`sns_logs.json`（265件）を `RAW_SNS_MENTIONS` にロードする。`AI_SENTIMENT` と `AI_CLASSIFY` を試し、旧版と同じく分類ラベルを自分で考えるチャレンジを入れる（そのまま実行してもエラーにならない初期ラベルを置く）。その後 `SUP_SNS_ANALYZED` を作り、LEDデスクライトの「ちらつき」投稿が10月以降に出ていることを集計で見せ、本編につなげる。最後に `AI_SIMILARITY` で投稿の商品名を `DIM_PRODUCTS` と名寄せする（呼び出し回数を抑えるため、候補はカテゴリで絞る）。
2. **広告クリエイティブ分析**：`ad_creatives.csv` と画像15枚を使う。`AI_COMPLETE` で画像の色・構図・印象を JSON で取り出し、`AI_CLASSIFY` で画像のスタイルを分類する。コピーは `AI_EXTRACT` で訴求の種類を取り出し、CTR・CVR と並べて `SUP_AD_CREATIVE_ANALYSIS` を作る。画像を扱えるモデルが東京リージョンで使えるかを先に確認し、使えない場合は別のモデルにする。
3. **通話の集約・絞り込み**：本編の `CALL_ANALYSIS` を使う。`AI_AGG` で LOT-2609-B の不具合通話をまとめて要約し、`AI_FILTER` で「返金を求めている」などの条件に合う通話を抜き出し、`AI_TRANSLATE` で要約を英訳する。
4. **店舗報告 PDF の表抽出（UC5）**：`RAW_DOCUMENTS` の店舗報告6本から、店舗別の月次売上を `AI_EXTRACT` で表として取り出して `SUP_STORE_SALES` を作り、`FACT_ORDERS` の EC 売上と月別に並べる。表を取り出す指定方法は公式ドキュメントで確認してから書く。
5. **マニュアルの画像抽出**：旧 Part 2 の 3-2 と同じく、`AI_PARSE_DOCUMENT` の `extract_images` で運用マニュアルの画像を取り出し、ストアドプロシージャで `EXTRACTED_IMAGES_STAGE` に保存して一覧を確認する。

## セットアップ・資料
- `setup_20261216.sql` の COPY FILES に `sns_logs.json`・`ad_creatives.csv`・`ad_images/*.png` を加え、`EXTRACTED_IMAGES_STAGE` の作成を追加する。
- 設計資料 8章の「補足パート用」の表に、3〜5 を追記する。
- チェックポイントは補足の対象にしない（後のパートで使わないため）。

## 検証
- 東京の検証環境で、更新した setup の COPY FILES と、補足の SQL を全セル実行する。各テーブルの件数、SNS の集計、店舗売上の抽出結果（PDF の数値と照合）、保存された画像の数を確認する。
- 補足を全部実行したときの AI クレジットを利用履歴で測り、ノートブックの料金の注意書きに目安として反映する。
- 本編（Part 2 の本編セル）が変わっていないことを確認してから、`pri_20261216` にコミット・push する。