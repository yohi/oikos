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

## 起動境界とLocal E2E

起動Runtimeは実市場Runnerではありません。`oikos.public_broker`は型付けされたOperationをBroker側でも検証し、専用Unix Socketを使います。現在のHTTPS TransportにはEgress Guardがないため、Network Socketを開く前に`PAPER_BLOCKED`を返します。`paper` Commandも引き続き拒否され、指定されたDBを作成・Openしません。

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

現行取引所Fee、数量・価格Increment、最小・最大注文数量、適用日はUNKNOWNです。固定版Schemaでは公式CandlestickのTimestamp境界が確認できないため、正規化は`NO_TRADE`を返します。確定足と推測しません。Public Observationは、Runtimeに結び付いた通信境界Evidenceと、Host/Path/Methodおよび有限上限へのOwner端末承認が実行ごとに必要です。Public Observationには現行Ruleの確認は必要ありません。Public Paperは引き続き拒否され、さらに現行Rule、市場状態、Data鮮度、Ledger Reconciliationの確認が必要です。

## Public Observationの状態

PUBLIC Source経路は、実Bubblewrap Worker、専用Unix Socket、Runtime Guard、Budget、Adapter、Storage、Manifestを使い、制御されたTransport Doubleでローカル検証します。このLocal E2Eは外部通信を行いません。別途Owner承認によるbitbank BTC/JPY Smoke Observationは2027-01-01に成功し、3 Attempt、3件保存、失敗0、Manifest COMPLETEでした。これは有限SmokeのEvidenceであり、長時間の接続継続性や現行取引Ruleを示すものではありません。

HTTPS TransportはDNS、接続、TLS、Response読込みを追跡可能な子Processで行い、Launcherは絶対期限、Runtime失効、Ctrl-Cで通信Processを停止・回収してからWorkerを停止します。通常停止が効かない場合は強制停止します。停止・回収と`INCOMPLETE` Manifest保存は外部通信なしで検証します。`paper`は引き続き`PAPER_BLOCKED`です。

既存の`observations/public-observation-smoke/`は完了済みの証拠です。再利用や上書きはしないでください。将来のSmokeには新しいRun IDと保存先を使い、別途Owner判断と端末承認を得てください。

```bash
python3 -m oikos observe \
  --public \
  --run-id public-observation-followup \
  --output-dir observations/public-observation-followup \
  --max-requests 3 \
  --max-duration-seconds 120
```

通信前に信頼されたLauncherはRuntime Identity、Run ID、保存先、対象`GET https://public.bitbank.cc:443`、Ticker/Depth/Circuit Breakの許可Path、BTC/JPY、Request上限3回、期限120秒、保存上限16 MiBを表示します。Ownerは表示されたRuntimeに対応する端末確認文字列を入力します。このCommandのAttempt上限は3回で、実行時間は120秒、最低空き容量は10 GiBです。注文、仮想注文、LLM推論は行いません。`observations`親Directoryは事前に必要です。既存Run Directoryは上書きしません。Ctrl-Cまたは期限超過時はHTTPS Processを先に停止してWorkerを止め、中断・期限超過時は`INCOMPLETE` Manifestを保存します。以前のSmokeは成功しましたが、本Implementation TaskではCollection Sessionや実市場の再観測を実行していません。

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

次の1時間Public Commandは実行手順の例であり、実装Taskでは実行していません。実市場収集を始めるには、別途Human Owner判断が必要です。親Directoryが存在し、保存先がまだないことを確認してください。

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

`observations/public-collection-1h/session-manifest.json`にSession全体のProfile／Policy Digest、Run Manifestの参照とDigest、Attempt数、Operation別保存数、欠測・失敗、Storage量、終了Statusと理由を記録します。開始済みRunは`runs/`の下に既存形式で保存します。予定した収集がすべて成功した場合だけSessionを完了扱いにし、部分収集を完全な時系列データとは扱いません。Public Paperは引き続き`PAPER_BLOCKED`です。
