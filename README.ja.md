# Oikos

[English](README.md)

> [!NOTE]
> この文書は[英語版](README.md)の日本語訳です。内容に差異がある場合は英語版を正とします。

AI支援型の戦略選択と決定論的な基準戦略を比較する、省トークン・シミュレーション優先の研究フレームワークです。

Historical MVPは固定された合成の過去データを、オフラインの仮想資産シミュレーターで実行します。Phase PではオフラインMock Forward Loopと、bitbank公式API Schemaに基づくFail-Closedの公開データAdapterを追加しました。起動作業では制限付きUnix Socket Broker、Bubblewrap隔離下のLocal Mock E2E、Storage Guardを追加しました。完全なRuntime通信境界の証明、現行取引Rule、Ownerの明示承認がそろうまで、実際の公開通信は無効です。

> [!IMPORTANT]
> HistoricalシミュレーションとMock Forwardテストはオフラインで動きます。標準ライブラリーのHTTPS Transportは独立Egress証明なしではSocketを開かず、`paper`は引き続き拒否されます。Bubblewrap IntegrationではLocal Mock Brokerだけを使います。実市場Request、実注文、実資金、LLM推論は使用しません。合成データの結果は実市場での収益性を示しません。本ソフトウェアは研究目的であり、投資助言ではありません。

## クイックスタート

Python 3.12以降が必要です。サードパーティーパッケージは不要です。

```bash
python3 -m oikos backtest \
  --data tests/fixtures/market.json \
  --policy tests/fixtures/policy.json \
  --db oikos-backtest.sqlite3 \
  --run-id fixture-backtest
```

リプレイ、Report、Pause、Resumeは[はじめに](docs/getting-started.ja.md)を参照してください。

## 機能

- 同じ決定論的エンジンによるオフラインBACKTESTとREPLAY。
- 各1万円で開始する独立した仮想ポートフォリオ。
- CASH、HOLD、FIXED_V1の比較。ProposalがないAI_SELECTは`NOT_RUN`。
- SQLiteを正本とする残高、Reservation、注文状態、Checkpoint。
- 合成コスト条件を明示する決定論的なJSONレポート。
- 同一Engine、Broker、SQLite Ledger、Checkpointを使うMock Forward処理。
- Frozen Dataset出力と、経済結果が一致するREPLAY。
- 固定された公開Request対応表と公式Response Schemaの正規化。独立Egress証明と完全な取引Ruleがない場合、公開Transportは無効です。
- 制限付きLength-Framed Unix Socket Brokerと有限回数のBubblewrap Mock E2E。実市場を有効化するCLIはありません。
- 隔離Workerによる有限回数のMock Observation、Raw Payloadの出所情報、Digest付きManifest。実市場Observationは引き続き無効です。

## 動作概要

固定された合成観測データを、因果関係を保つOikosの時計と決定論的シミュレーターに渡します。仮想状態はSQLiteが所有し、比較グループは相互に独立しています。Mock Forwardテストは注入されたオフラインFixtureを使います。Python標準ライブラリーのHTTPS Transportは実装済みですが、Policyと独立Egress Guardの両方が検証されるまではSocketを開きません。この環境では証明と現行取引Ruleが未確認です。

## ドキュメント

| 目的 | 参照先 |
| --- | --- |
| Historical MVPを実行する | [はじめに](docs/getting-started.ja.md) |
| 技術要件を理解する | [仕様書](SPEC.md) |
| OSS選定と設計理由を理解する | [設計記録](docs/superpowers/specs/2026-12-06-oikos-design.md) |
| 実装の進め方を理解する | [実装計画](docs/superpowers/plans/2026-12-07-oikos-implementation.md) |
| AIエージェントで開発する | [エージェント指示](AGENTS.md) |

## 開発状況

Phase H Historical MVP、Phase PのMock Forward E2E、Bubblewrap隔離下のMock ForwardおよびMock Observation E2Eをオフライン実行できます。`observe` Commandは`--mock`が必須です。Runtime通信境界の証明とHuman Ownerの明示承認が未取得のため、実市場通信は無効です。Public Paperには現行取引Ruleの確認も必要です。AI Strategistと実市場評価は未実装です。

## ライセンス

[LICENSE](LICENSE) を参照してください。
