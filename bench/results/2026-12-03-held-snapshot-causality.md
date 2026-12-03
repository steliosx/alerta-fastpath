# Holding a read snapshot increased WAL for two frequently updated sender rows

Holding a read-only PostgreSQL snapshot for 800 ms once per second reproduced the high sender WAL seen with slower history requests. The two desk clients used indexed history throughout this experiment. Both senders submitted the same fixed offers and got the same successful receipts. On the original fixture, releasing the snapshot before the 800 ms wait yielded **400 heap-only updates (HOT)**. Holding it through that same wait yielded **18 HOT and 382 ordinary updates**, with almost 3.1 MB of alerts-heap full-page images. [Source attribution](2026-12-03-mixed-wal-attribution.md) · [Hosted PostgreSQL 18.7 run](https://github.com/steliosx/alerta-fastpath/actions/runs/47045149726)

## Original heap, identical application and traffic

Each condition combines two fresh four-second trials in reversed order. The two senders each offered 25 updates per second. Every cell accepted all 400 updates and the desks received 16 byte-verified 1,000-entry responses. A fifth database session acquired a repeatable-read snapshot once per second. The control committed before waiting, and the treatment committed after waiting. A separate observer verified the session's state and whether it held `backend_xmin` twice during each wait.

| Wait duration per second | Snapshot during wait | HOT / ordinary sender updates | Alerts-heap full-page image bytes | Whole-cluster WAL bytes per accepted update |
|---|---|---:|---:|---:|
| 40 ms | Released | 400 / 0 | 0 | 512 |
| 40 ms | Held | 400 / 0 | 0 | 514 |
| 200 ms | Released | 400 / 0 | 0 | 1,427 |
| 200 ms | Held | 18 / 382 | 2,998,208 | 8,804 |
| 800 ms | Released | 400 / 0 | 0 | 519 |
| 800 ms | Held | 18 / 382 | 3,055,080 | 8,996 |

At both 200 and 800 ms, the original layout produced exactly 191 ordinary updates in each of the two held trials, and zero in both corresponding released trials. The observer saw an idle transaction with a held xmin aged by up to 32 and 76 transaction IDs respectively. Released sessions were idle with no xmin. The 200 ms released control illustrates that the whole-cluster WAL denominator can include maintenance elsewhere even when the application has zero ordinary sender updates and zero alerts-heap images.

The alternative result was testable: verified long pins might have kept all updates HOT and produced no additional alerts-heap images compared with equal committed sleeps. The measured long pins caused both more ordinary updates and more page images without running an extra table scan. A 40 ms pin produced neither effect on this layout. Snapshot lifetime can therefore account for the same kind of WAL amplification seen in the previous flat-read benchmark. It does not establish that every byte of that earlier run had this cause.

## Heap layout changes the effect

The original fixture put both hot parents on one page with 3,148 free bytes shared between them before warmup. Two other layouts were identically ordered by a disposable clustering index, then measured after dropping that index. This placed Zabbix and generic parents on distinct pages among 100,000 background alerts. The two hot tuples occupied 424 and 376 bytes respectively.

| Repacked heap | Free bytes on Zabbix / generic pages before warmup | Ordinary updates with 800 ms released / held | Alerts-heap FPI bytes with 800 ms released / held |
|---|---:|---:|---:|
| Fillfactor 100 | 188 / 228 | 8 / 233 | 79,368 / 1,539,396 |
| Fillfactor 70 | 2,996 / 3,068 | 0 / 34 | 0 / 152,912 |

The repacked fillfactor-70 case kept all 400 updates HOT at 200 ms. At 800 ms it recorded 18 and 16 ordinary updates in the two held trials. Available space and whether the hot rows share a page both matter. A fillfactor change trades space and scan density for future update headroom. This experiment does not establish a production fillfactor, a universal duration threshold, or the cost of repacking a live database.

## Reproduce and interpret

One PostgreSQL 18.7 hosted runner exercised 36 large-fixture phases across three layouts, three nominal durations, held versus released, and two repetitions. The same compiled Fastpath wheel served every phase at product commit `b8bd741adaecc9a5a2874ee0d7c83933a8f73173`. The run validated 7,200 accepted duplicate updates and 288 authenticated desk reads. Its 288 independent observations checked both the active xmin and the expected session state. Distinct alert-update WAL records matched the number of accepted POSTs in every phase. Physical relation measurements counted FPI bytes specifically for the alerts heap. Raw timings and fixed-offer delays are retained.

All traffic used private local sockets and loopback HTTP with two unusually busy alert rows. The lab used fresh clones after a PostgreSQL checkpoint and warmup requests. A different arrival rate, spread across more hot keys, heap occupancy, query duration, checkpoint interval or WAL settings can give a different result. To evaluate your own deployment, match the active snapshot durations, per-alert duplicate rate and current table layout. Monitor HOT versus ordinary updates and application-table WAL alongside HTTP latency. A cross-site replay drill is still needed to measure standby lag and risk during promotion. [Benchmark harness](https://github.com/steliosx/alerta-fastpath/blob/8d81eea/bench/held_snapshot_history.py) · [Summary checker](https://github.com/steliosx/alerta-fastpath/blob/94f9db7/bench/summarize_held_snapshot.py) · [1k smoke](2026-12-03-held-snapshot-1000.json.gz) · [100k raw report](2026-12-03-held-snapshot-100000.json.gz) · [Verified cell summary](2026-12-03-held-snapshot-summary.json)

```sh
export FASTPATH_PG_BINDIR=/usr/lib/postgresql/18/bin
python bench/held_snapshot_history.py --disposable-local --product b8bd741adaecc9a5a2874ee0d7c83933a8f73173 --rows 100000 > snapshot.json
python bench/summarize_held_snapshot.py snapshot.json
```
