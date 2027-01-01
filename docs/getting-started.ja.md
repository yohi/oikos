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

結果はJSONで標準出力に出力されます。エラーは標準エラーに出力されます。データ、取引ルール、手数料、流動性、スリッページは合成シナリオです。bitbankの市場ルールではなく、実市場での収益性を示すものでもありません。記録済み公開データとPublic Paperは[後述](#記録済み公開データと-public-paper)を参照してください。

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
- Historical MVPは取引所アダプター、公開・Private API、実注文、外部依存、LLM推論を使用しません。
- 手数料、丸め、スプレッド、スリッページ、流動性は明示した合成条件です。実際の取引所ルールと実市場での収益性は未検証です。
- 実際のサブスクリプション資金への充当額は常に0円です。

技術要件の正本は[仕様書](../SPEC.md)です。

## 記録済み公開データと Public Paper

記録済みデータ評価は、取得済みの観測を再生するものです。Forward Paperの実績ではありません。Public Paperは、承認した有限Sessionの収集に合わせて仮想取引します。どちらも実注文や実資金は使いません。

bitbank BTC/JPY Ruleは状態ごとに[仕様書](../SPEC.md#recorded-public-evaluation-and-public-paper)へ記載しています。最小注文金額1 JPYと、仮想ポートフォリオに不利な方向への1 JPY単位の丸めは、Ownerが承認した仮定であり、確認済みの取引所Ruleではありません。Policyは`policies/bitbank-btc_jpy-public.json`です。Live開始に使えるRule確認は2027-01-01T18:30Zから7日で失効します。出典を再確認し、RecordとPolicyを同時に更新してください。

記録済みSessionのオフライン評価（通信なし）。出力先は新規ファイルにしてください。元のDirectoryは変更しません。

```bash
P=policies/bitbank-btc_jpy-public.json
S=observations/public-collection-1h
E=evaluation/public-collection-1h

# 検証のみ
python3 -m oikos recorded --session $S --policy $P

# 出力してオフライン評価
python3 -m oikos recorded --session $S --policy $P \
  --output $E/dataset.json --lineage $E/lineage.json
python3 -m oikos replay --data $E/dataset.json --policy $P \
  --db $E/eval.sqlite3 --run-id recorded-1h

# Reportの再生成
python3 -m oikos report --db $E/eval.sqlite3 --run-id recorded-1h \
  --lineage $E/lineage.json

# Ledgerの照合
python3 -m oikos reconcile --db $E/eval.sqlite3 --run-id recorded-1h
```

Rule確認時刻より前のデータは`CONDITIONAL_SIMULATION`と表示します。Sessionの最初のDepthは、それ以前の市場状態がないため除外します。CASHとHOLDは評価し、FIXED_V1は確定足を検証できないため`NOT_EVALUATED`、AI_SELECTは`NOT_RUN`です。

### Public Paperの実行（別途Owner判断が必要）

次のCommandは実市場に対して**未実行**です。Sessionの上限、Rule、Ledger、仮想注文を行うことを表示し、端末で確認文字列の完全一致を要求します。実行ごとに新しいIDと保存先を使ってください。

```bash
test -d observations || mkdir -m 700 observations
TMPDIR=/tmp /usr/bin/python3 -m oikos paper --public \
  --policy policies/bitbank-btc_jpy-public.json \
  --db evaluation/public-paper-001/paper.sqlite3 \
  --run-id public-paper-001 \
  --session-id public-paper-001 \
  --output-dir observations/public-paper-001 \
  --max-duration-seconds 600 \
  --max-runs 5 \
  --max-requests 15
```

`--public`のない`paper`は引き続き`PAPER_BLOCKED`で終了します。停止するには同じ端末でCtrl-Cを押します。実行中ProcessがLedgerを占有するため、Pauseは終了後に実行してください。PauseまたはHalt状態のRunは開始できません。

```bash
python3 -m oikos pause --db evaluation/public-paper-001/paper.sqlite3 \
  --run-id public-paper-001
python3 -m oikos reconcile --db evaluation/public-paper-001/paper.sqlite3 \
  --run-id public-paper-001
python3 -m oikos report --db evaluation/public-paper-001/paper.sqlite3 \
  --run-id public-paper-001
```

市場状態の一時的な異常やRunの欠落で120秒を超える間隔が空くと、Runは永続的にHaltします。DBを削除やResetせず、停止理由を確認してから新しいRun IDを使ってください。

## 起動境界とLocal E2E

起動Runtimeは実市場Runnerではありません。`oikos.public_broker`は型付けされたOperationをBroker側でも検証し、専用Unix Socketを使います。現在のHTTPS TransportにはEgress Guardがないため、Network Socketを開く前に`PAPER_BLOCKED`を返します。`--public`のない`paper`も引き続き拒否され、指定されたDBを作成・Openしません。

Bubblewrapが利用できる場合、Test SuiteにはHost Integration Testがあります。Host TCP、IPv6、UDP Listenerと専用Socketを使う境界Test、Bubblewrap内でMock Forwardを行いFrozen Dataset Export後にREPLAYするTest、実際のBubblewrap Worker、Unix Socket Broker、Adapter、Storage、Manifestを通るMock Observation Testを含みます。すべてLocal Test Transportだけを使用します。

```bash
python3 -m unittest discover -s tests -p test_activation.py -v
```

Bubblewrap ChildにはRead-OnlyのApplication Tree、分離されたPrivate StateとRuntime Directory、独立Network Namespace、専用Broker Socketだけを公開します。Runtime Mountは明示指定が必要です。`/`、User Home、Linuxbrew全体、Credential、Host Service SocketをBindしてはいけません。Bubblewrap起動失敗時にSandbox外で実行するFallbackはありません。

`PaperLoop`はPollごとにSQLite DBとWAL/SHM/Journalの空き容量を確認し、Response用の容量も予約します。初期値は空き10 GiB以上、計測Ledger容量1 GiB以下です。これはLogやExport Datasetに対する厳密な上限ではありません。Datasetの既存4 MiB制限は維持します。Guard発動時は永続Data Haltを試みます。SQLiteへのHalt書込みが失敗した場合は、その失敗を報告します。自動Restartや確認なしのResumeは禁止です。

## 有限回数のMock Observation

Observation CLIでは`--mock`または`--public`によるSourceの明示が必要です。`--mock`はオフライン経路で、実市場へのHTTPS Requestは行いません。`--public`で公開観測を行うには、Runtimeと有限Request Profileに対する端末でのOwner承認が別途必要です。`--public`の指定だけでは通信は許可されません。

```bash
mkdir -m 700 observations
python3 -m oikos observe \
  --mock \
  --run-id mock-observation-example \
  --output-dir observations/mock-observation-example \
  --max-requests 3 \
  --max-duration-seconds 15
```

このMock手順では、出力先は未作成で、親Directoryは作成済みである必要があります。固定WorkerをBubblewrap内で起動し、許可されたOperationだけをLocal Unix Socket Broker経由で実行します。Raw Payload、正規化データ、出所情報、Digest付きManifestを保存します。Request上限は10回、実行時間上限は120秒です。`--mock`と`--public`のどちらも指定しない場合、出力先を作成せず失敗します。Mock実行は公開通信の承認や現行取引Ruleの証拠ではありません。

保存した各行では、Brokerが確認したUTC受信時刻とOperationをRaw Payload Digestに結び付け、保存時刻は別に記録します。Manifestを完了扱いにするには、設定したAttempt上限、BrokerとTransportの件数、Operation順序、Payload Receiptが一致する必要があります。起動とWorker停止には期限を設け、終端Manifestの保存失敗は完了扱いにせず明示します。

Ruleの状態は[仕様書](../SPEC.md#recorded-public-evaluation-and-public-paper)に記録しています。固定版Schemaでは公式CandlestickのTimestamp境界が確認できないため、正規化は`NO_TRADE`を返します。確定足と推測しません。Public Observationは、Runtimeに結び付いた通信境界Evidenceと、Host/Path/Methodおよび有限上限へのOwner端末承認が実行ごとに必要です。Public Observationには現行Ruleの確認は必要ありません。Public Paperにはさらに、確認済みの現行Rule（承認済みの仮定2項目を含む）、市場状態、Data鮮度、Ledger Reconciliationの確認が必要です。

## Public Observationの状態

PUBLIC Source経路は、実Bubblewrap Worker、専用Unix Socket、Runtime Guard、Budget、Adapter、Storage、Manifestを使い、制御されたTransport Doubleでローカル検証します。このLocal E2Eは外部通信を行いません。別途Owner承認によるbitbank BTC/JPY Smoke Observationは2027-01-01に成功し、3 Attempt、3件保存、失敗0、Manifest COMPLETEでした。これは有限SmokeのEvidenceであり、長時間の接続継続性や現行取引Ruleを示すものではありません。

HTTPS TransportはDNS、接続、TLS、Response読込みを追跡可能な子Processで行い、Launcherは絶対期限、Runtime失効、Ctrl-Cで通信Processを停止・回収してからWorkerを停止します。通常停止が効かない場合は強制停止します。停止・回収と`INCOMPLETE` Manifest保存は外部通信なしで検証します。

既存の`observations/public-observation-smoke/`は完了済みの証拠です。再利用や上書きはしないでください。将来のSmokeには新しいRun IDと保存先を使い、別途Owner判断と端末承認を得てください。

```bash
python3 -m oikos observe \
  --public \
  --run-id public-observation-followup \
  --output-dir observations/public-observation-followup \
  --max-requests 3 \
  --max-duration-seconds 120
```

通信前に信頼されたLauncherはRuntime Identity、Run ID、保存先、対象`GET https://public.bitbank.cc:443`、Ticker/Depth/Circuit Breakの許可Path、BTC/JPY、Request上限3回、期限120秒、保存上限16 MiBを表示します。Ownerは表示されたRuntimeに対応する端末確認文字列を入力します。このCommandのAttempt上限は3回で、実行時間は120秒、最低空き容量は10 GiBです。注文、仮想注文、LLM推論は行いません。`observations`親Directoryは事前に必要です。既存Run Directoryは上書きしません。Ctrl-Cまたは期限超過時はHTTPS Processを先に停止してWorkerを止め、中断・期限超過時は`INCOMPLETE` Manifestを保存します。

## 有限Collection Session

`collect`は既存の有限Observation Runを順番に実行するForeground Sessionです。通信には`--public`の明示指定と、Ownerによる端末承認が必要です。SupervisorはSession承認をMemory上にだけ保持します。各Runの開始時には既存Launcherが実際のRuntime Identityを確認し、Run専用の短命承認を発行します。Supervisorの再起動後に承認を復元することはありません。`--mock`からPublicへのFallbackはありません。制御TransportのTestも外部HTTPSを使いません。

オフラインで2 Runを試すCommand:

```bash
mkdir -m 700 observations
TMPDIR=/tmp /usr/bin/python3 -m oikos collect \
  --mock \
  --session-id mock-collection-example \
  --output-dir observations/mock-collection-example \
  --interval-seconds 60 \
  --max-duration-seconds 180 \
  --max-runs 2 \
  --max-requests 6
```

Runごとの上限は3 Attempt、120秒です。Session全体の上限は60秒間隔、3,600秒、60 Run、180 Attempt、管理対象Storage 16 MiB、空き容量10 GiBです。Sessionの残り時間が60秒未満の場合は、新しいRunを開始しません。Runを並行実行せず、遅れを取り戻す連続実行もしません。同じForeground TerminalでCtrl-Cを押すと停止します。実行中Runは既存の通信ProcessとWorkerの停止・回収処理を通り、終端Evidenceを保存します。RunやManifestが不完全な場合、Sessionを停止します。

次のCommandによる1時間Sessionは2027-01-02 JSTに実行済みです（59 Run完了）。`observations/public-collection-1h/`は既存の証拠なので再利用しないでください。再度実行するには別途Human Owner判断と、新しいSession IDと保存先が必要です。親Directoryが存在し、保存先がまだないことを確認してください。

```bash
test -d observations || mkdir -m 700 observations
TMPDIR=/tmp /usr/bin/python3 -m oikos collect \
  --public \
  --session-id public-collection-1h \
  --output-dir observations/public-collection-1h \
  --interval-seconds 60 \
  --max-duration-seconds 3600 \
  --max-runs 60 \
  --max-requests 180
```

通信前に信頼されたSupervisorはSession ID、Application/Policy Identity、保存先、Source、bitbank BTC/JPYの固定GET Path、間隔、期間、Run／Attempt／Storage上限、空き容量、停止方法、注文・推論を行わないことを表示します。Ownerは同じ端末で表示されたSession確認文字列を入力します。端末なし、拒否、入力違い、Timeoutの場合は通信しません。停止するには同じ端末でCtrl-Cを押します。Supervisorを二重起動しないでください。

`observations/public-collection-1h/session-manifest.json`にSession全体のProfile／Policy Digest、Run Manifestの参照とDigest、Attempt数、Operation別保存数、欠測・失敗、Storage量、終了Statusと理由を記録します。開始済みRunは`runs/`の下に既存形式で保存します。予定した収集がすべて成功した場合だけSessionを完了扱いにし、部分収集を完全な時系列データとは扱いません。`collect`は仮想注文を行いません。
