# はじめに

Oikos Historical MVPは、固定された合成データを使い、完全にオフラインで実行します。Python標準ライブラリー以外の依存関係はありません。Python 3.12以降を使用してください。

このリポジトリーでは、以下の手順を`python3 -m oikos`で実行して確認しました。新しい実行には新しいデータベースと実行IDを使用してください。リセットコマンドはありません。

## バックテスト

```bash
python3 -m oikos backtest \
  --data tests/fixtures/market.json \
  --policy tests/fixtures/policy.json \
  --db oikos-backtest.sqlite3 \
  --run-id fixture-backtest
```

結果はJSONで標準出力に出力されます。エラーは標準エラーに出力されます。データ、取引ルール、手数料、流動性、スリッページは合成シナリオです。bitbankの市場ルールではなく、実市場での収益性を示すものでもありません。

## 時系列リプレイ

```bash
python3 -m oikos replay \
  --data tests/fixtures/market.json \
  --policy tests/fixtures/policy.json \
  --db oikos-replay.sqlite3 \
  --run-id fixture-replay
```

バックテストとリプレイは同じオフラインエンジンと執行モデルを使用します。モード名と実行IDのIdentityは異なりますが、同じfixtureとpolicyでは経済的な結果が一致します。

## Reportの再生成とPause / Resume

```bash
python3 -m oikos report --db oikos-backtest.sqlite3 --run-id fixture-backtest
python3 -m oikos pause --db oikos-backtest.sqlite3 --run-id fixture-backtest
python3 -m oikos resume --db oikos-backtest.sqlite3 --run-id fixture-backtest
```

Pause状態はSQLiteに保存されます。未約定注文の取消しと未使用Reservationの解放は、policyの`cancel_on_pause`設定に依存します。`false`の場合は注文を取り消さずReservationも保持し、`true`の場合は`Ledger.set_state`が未約定注文を取り消してReservationを解放します。Resumeで解除できるのは手動Pauseだけです。停止状態や不整合のある実行は、このコマンドでは再開できません。同じ実行ID、policy、固定データで再実行すると、既存のSQLite台帳を安全に再開します。

## 範囲と制約

- CASH、HOLD、FIXED、AI_SELECTは、それぞれ独立した仮想資金10,000円で開始します。
- CASH、HOLD、FIXED_V1をオフラインで評価します。ProposalがないためAI_SELECTは`NOT_RUN`であり、成績を捏造しません。
- 取引所アダプター、公開・Private API、実注文、外部依存、LLM推論は使用しません。
- 手数料、丸め、スプレッド、スリッページ、流動性は明示した合成条件です。実際の取引所ルールと実市場での収益性は未検証です。
- 実際のサブスクリプション資金への充当額は常に0円です。

技術要件の正本は[仕様書](../SPEC.md)です。

## Forward Paperの状態

`paper` CLIはFail-Closed Gateとしてのみ存在します。現在はデータベースを開いたり通信したりする前に`PAPER_BLOCKED`で終了します。

```bash
python3 -m oikos paper \
  --policy tests/fixtures/policy.json \
  --db oikos-paper.sqlite3 \
  --run-id paper-example \
  --max-polls 1
```

これは想定された拒否です。Python標準ライブラリーのHTTPS Transportと公式Response Schema正規化処理はありますが、独立したEgress境界は未検証です。テスト内ではオフラインMock Transportを使って`PaperLoop`を実行できますが、実市場接続ではありません。このCLIを検証済みの公開Forward Paper実行として扱わないでください。現在の手数料、最小数量、精度も確定していません。

Public Policyは固定版の公式API仕様にあるBTC/JPYのRead Pathだけを対応付けます。Mock Responseは実際の通信やNetwork Isolationの証明にはなりません。Historical BACKTESTとREPLAYは引き続きオフラインで利用できますが、合成Ruleはbitbankの現在または過去の取引Ruleではありません。
