# Oikos

[English](README.md)

> [!NOTE]
> この文書は[英語版](README.md)の日本語訳です。内容に差異がある場合は英語版を正とします。

AI支援型の戦略選択と決定論的な基準戦略を比較する、省トークン・シミュレーション優先の研究フレームワークです。

Historical MVPは固定された合成の過去データを、オフラインの仮想資産シミュレーターで実行します。Phase PではオフラインMock Forward Loopと、bitbank公式API Schemaに基づくFail-Closedの公開データAdapterを追加しました。起動作業では制限付きUnix Socket Broker、Bubblewrap隔離下のObservation Worker、Runtimeに結び付くOwner承認結線、Storage Guardを追加しました。PUBLIC Source経路は制御TransportによるLocal E2Eで確認します。HTTPS通信はLauncherが追跡・停止・回収できる専用Process内で実行し、絶対期限での停止をローカル検証します。

> [!IMPORTANT]
> HistoricalシミュレーションとMock Forwardテストはオフラインで動きます。Owner承認によるbitbank BTC/JPYの有限Smoke Observationは成功しました。実市場でのCollection Sessionは未実行です。`collect --public`には有限Session承認と、各RunでRuntimeに結び付いた承認が必要です。`paper`は引き続き拒否されます。Local Integration Testは制御Transportだけを使用します。実注文、実資金、LLM推論は使用しません。合成データの結果は実市場での収益性を示しません。本ソフトウェアは研究目的であり、投資助言ではありません。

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
- 固定された公開Request対応表と公式Response Schemaの正規化。Public HTTPSはOwner端末承認が必要で、Public Paperは現行取引Ruleの確認が完了するまで拒否されます。
- 制限付きLength-Framed Unix Socket Brokerと有限回数のBubblewrap Mock E2E。`observe --public`はFail-Closedであり、実市場通信の承認ではありません。
- 隔離Workerによる有限回数のMock Observationと制御TransportによるPUBLIC Source Local E2E、Raw Payloadの出所情報、Digest付きManifest。DNS/HTTPS処理Processの停止はローカルで検証し、外部接続は未実施です。
- 既存の有限Runを順次実行するForeground Collection Session、集約承認・Attempt／期限／容量制約、Digest付きSession Manifest。

## 動作概要

固定された合成観測データを、因果関係を保つOikosの時計と決定論的シミュレーターに渡します。仮想状態はSQLiteが所有し、比較グループは相互に独立しています。Mock Forwardテストは注入されたオフラインFixtureを使います。Python標準ライブラリーのHTTPS TransportはTLS検証、固定Allowlist、Runtime Guardを備えます。DNS、接続、TLS、Response読込みは個別の子Processで行い、Launcherが停止・回収します。有限Public Smoke Observationは成功しましたが、長時間の接続継続性と現行取引Ruleは未検証です。

## ドキュメント

| 目的 | 参照先 |
| --- | --- |
| Historical MVPを実行する | [はじめに](docs/getting-started.ja.md) |
| 技術要件を理解する | [仕様書](SPEC.md) |
| OSS選定と設計理由を理解する | [設計記録](docs/superpowers/specs/2026-12-06-oikos-design.md) |
| 実装の進め方を理解する | [実装計画](docs/superpowers/plans/2026-12-07-oikos-implementation.md) |
| AIエージェントで開発する | [エージェント指示](AGENTS.md) |

## 開発状況

Phase H Historical MVP、Phase PのMock Forward E2E、Bubblewrap隔離下のMock Observation、有限Collection Sessionを実装しています。`observe --mock`と`collect --mock`はオフラインです。Owner承認による有限`observe --public` Smokeは成功しました。`collect --public`による実市場の継続収集は未実施で、別途Session承認が必要です。Public Paperは`PAPER_BLOCKED`で、現行取引Ruleの確認も必要です。AI Strategistと実市場評価は未実装です。

## ライセンス

[LICENSE](LICENSE) を参照してください。
