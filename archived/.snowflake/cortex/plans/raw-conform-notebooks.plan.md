# Part 1（raw 作成）／Part 2（raw → conform）への再構成

## 方針
- **Part 1 = raw データの作成**：構造化 CSV のロード、音声10件の文字起こし、PDF 11件のページ単位解析を参加者が全件実行する。
- **Part 2 = raw から conform を作る**：AI 関数を5件で試してから全件の conform テーブルを作り、最後に集計で不具合ロットの急増を数字で見せる。
- 旧 `part1_data_ingest.ipynb`・`part2_data_process.ipynb` の構成を踏襲する：はじめに（前提・処理内容・生成テーブル）→ 番号付きセクション → `display_image` による図解（`images/part1`, `images/part2` の既存画像）→「試してみよう」（LIMIT 5）→ CTAS → 件数確認 → まとめ（作成テーブル・使用関数・次のステップ）。セル冒頭のコメント罫線、日本語コメントも同じ書き方にする。
- SQL セルは旧ノートブックと同じ形式（`language: sql`、`name` と `resultVariableName` が一致）にそろえる。現在の新ノートブックはこの2つが欠けているため作り直す。マークダウン内の重複 SQL は削除する。
- テーブル名は後半（Part 3 以降、Tei さん担当）の前提を変えない：`CALL_TRANSCRIPTS`, `DOC_PARSED`, `CALL_ANALYSIS`, `DOC_ATTRIBUTES`, `KNOWLEDGE_CHUNKS`。

## Part 1：raw データの作成（`part1_20261216.ipynb`）
1. 環境設定（ロール・ウェアハウス・スキーマ）と図解表示用の関数。
2. 構造化データのロード：`setup_20261216.sql` にある `PRODUCTS`/`CUSTOMERS`/`ORDERS`/`RAW_CALL_TRANSCRIPTS` の CREATE と COPY INTO を Part 1 に移す（旧 Part 1 と同じく、参加者がロードを体験する）。setup はインフラ（DB・ステージ・Git・ファイルコピー）だけにする。
3. 音声の文字起こし：`AI_TRANSCRIBE` を1件で試してから、10件をまとめて処理し、文字起こし済み88件と合わせて `CALL_TRANSCRIPTS`（98件）を作る。後の集計でロットとつなぐため `order_id` 列も残す。
4. PDF の解析：`AI_PARSE_DOCUMENT`（LAYOUT, page_split）を1件で試してから、11ファイルを `DOC_PARSED`（99ページ）にする。
5. 件数確認とまとめ。サンプル音声は本題（照明の不具合）と関係が薄いため、説明文で「音声の文字起こし体験用」と明記する。

## Part 2：raw → conform（`part2_20261216.ipynb`）
1. AI 関数を試してみよう（各 LIMIT 5）：`AI_EXTRACT` で通話から種別・商品カテゴリ・感情・解約リスク・要約を抽出、`AI_REDACT` で個人情報をマスクする前後を比較。選択肢を指定すると結果がそろいやすいことを、旧 Part 2 のコメントと同じ形で示す。
2. conform テーブルの作成：検証済みの `tools/verify/03_ai_process.sql` のロジックで `CALL_ANALYSIS`（98件）と `DOC_ATTRIBUTES`（11件）を作る。選択肢外の値を SQL で後処理する意図も説明する。
3. 集計で成果を見る：月別・種別の通話件数と、`ORDERS` のロット別返品率を並べ、10月以降の LOT-2609-B の急増を確認する。
4. 検索用チャンクの作成：`tools/verify/05_search.sql` と同じロジックで `KNOWLEDGE_CHUNKS`（200件）を作る（Search サービスの作成は Part 3）。
5. 件数確認とまとめ。

## 復帰手順（チェックポイント）
- 検証環境の全件結果を CSV に書き出して `data/checkpoint/` に置き、`checkpoint_20261216.sql` は Git 経由でステージにコピーして COPY INTO で読み込む形に書き換える。どのアカウントでも講師の事前準備なしで動く。`product_ids` などの ARRAY 列は JSON 文字列から復元する。
- 同アカウント内のクローン方式は廃止し、`tools/prepare_checkpoint_20261216.sql` を削除する。検証環境に作った `GLACIERSTYLE_DB.HANDSON_CHECKPOINT_20261216` スキーマの DROP は、実行前に確認を取る。

## コストと検証
- 全件処理（文字起こし10件、PDF 99ページ、通話98件の抽出・マスク）の AI クレジット消費を、検証環境の利用履歴で測る。$40 の上限に対する割合を報告し、大きく超える場合は件数を絞る案を出して判断を仰ぐ。
- 東京の検証環境で、setup → Part 1 → Part 2 を通しで実行し、件数（98 / 99 / 98 / 11 / 200）と集計結果を確認する。さらに、チェックポイントだけで Part 2 終了時点まで復元できることを確認する。
- 完了後に `pri_20261216` へコミット・push する。