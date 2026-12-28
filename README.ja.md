# Oikos

[English](README.md)

> [!NOTE]
> この文書は[英語版](README.md)の日本語訳です。内容に差異がある場合は英語版を正とします。

AI支援型の戦略選択と決定論的な基準戦略を比較する、省トークン・シミュレーション優先の研究フレームワークです。

Historical MVPは固定された合成の過去データを、オフラインの仮想資産シミュレーターで実行します。実資金は使用しません。

> [!IMPORTANT]
> Historical MVPのみを実装しています。このシミュレーターは取引所に接続せず、実注文やLLM推論を行いません。合成データの結果は実市場での収益性を示しません。本ソフトウェアは研究目的であり、投資助言ではありません。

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

## 動作概要

固定された合成観測データを、因果関係を保つOikosの時計と決定論的シミュレーターに渡します。仮想状態はSQLiteが所有し、比較グループは相互に独立しています。取引所の認証情報、API、外部ネットワーク接続は使用しません。

## ドキュメント

| 目的 | 参照先 |
| --- | --- |
| Historical MVPを実行する | [はじめに](docs/getting-started.ja.md) |
| 技術要件を理解する | [仕様書](SPEC.md) |
| OSS選定と設計理由を理解する | [設計記録](docs/superpowers/specs/2026-12-06-oikos-design.md) |
| 実装の進め方を理解する | [実装計画](docs/superpowers/plans/2026-12-07-oikos-implementation.md) |
| AIエージェントで開発する | [エージェント指示](AGENTS.md) |

## 開発状況

Phase H Historical MVPを合成データでオフライン実行できます。公開市場アダプター、AI Strategist、Forward Paper運用、実市場評価は未実装です。

## ライセンス

[LICENSE](LICENSE) を参照してください。
