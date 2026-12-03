# Adaptive history parent trial

This is a SQL experiment for the global PostgreSQL history feed. Run it on a disposable cluster. The application has no dependency on the trial functions or indexes.

The flat reference expands each eligible parent's first 100 array entries, then orders by event time descending with NULL first, parent ID ascending and array ordinality ascending. The shipped endpoint orders by event time alone. Parent ID and position choose one legal order within equal times. An event ID may repeat within or across alerts. Every winning row is compared in full and in order.

The parent index stores the maximum of one-element timestamp arrays. PostgreSQL compares an array containing a NULL element above one containing a real positive infinity. A parent with no events produces SQL NULL and stays out of the partial index. A second index prefixes this key with customer for tenant reads. Both indexes carry one key per nonempty parent.

For a page with offset O and size N, let K = O + N. The query reads and expands the first ceil(K/8) eligible parents in parent-peak and ID order. If those seed events contain at least K entries, their actual Kth timestamp gives a lower bound on the global Kth timestamp. Additional parents qualify when their peak meets or exceeds that value, including all equal times. With fewer than K seed entries, the lower bound is negative infinity and retains every other eligible parent. The union always considers at most K parents. Any parent beyond that cap already has K preceding parents, each contributing an event before its best event under the selected timestamp, parent and ordinal order. Reuse the seed rows, choose the requested page from the combined events, then fetch parent metadata only for those winners. The bound and page operate inside one statement snapshot.

The three control forms are the flat total-order scan, PR #13's original indexed K parents, and a fixed K-parent query using the same partial indexes and metadata hydration as the adaptive query. The regular fixture preserves PR #13's distributions and checks all four queries before and after its 375 individual changes. A separate small adversarial database checks our two candidates against the flat reference with thousands of tied NULL times, real infinities of each sign, empty and NULL arrays, missing entries, non-unit array lower bounds, multidimensional arrays, cutoffs beyond the stored history limit, repeated IDs and multi-tenant filters. The original PR #13 sentinel conflates real positive infinity with a missing event timestamp, so the adversarial gate covers the new index and its fixed-K control.

Use PostgreSQL 18 tools and the same Fastpath Python environment as the other history trials. `FASTPATH_PG_BINDIR` and `FASTPATH_PG_SHAREDIR` can select an existing private install. Each command creates and cleans up its own Unix-socket-only cluster. Put output outside the checkout or use a deliberate evidence branch.

```bash
python -m unittest bench.test_adaptive_history_trial
python bench/adaptive_history_trial.py --disposable-local --rows 1000 --samples 4 > adaptive-1k.json
python bench/adaptive_history_trial.py --disposable-local --rows 100000 --samples 4 > adaptive-100k.json
```

The report contains rotated EXPLAIN ANALYZE samples, first full plans, parent and seed event counts, buffer activity, per-index sizes and WAL per commit. The WAL method uses the established local settings with full-page writes and autovacuum disabled. These are warm sequential SQL timings, excluding HTTP transfer, Python response conversion, lock contention and production checkpoint traffic. Compare the admin 1,000-event page with small and tenant-scoped pages. Check whether fewer expanded parents save end-to-end time after index and write costs. Statistical ties, shallow histories and narrow predicates may give the adaptive step little work to eliminate.

## End-to-end history HTTP comparison

The HTTP trial exports the combined Fastpath product at `5e6c99290b54c6cfe1d78c49a392026fd789bf09` twice. Only the PostgreSQL history query and its pagination differ in the second disposable export. Both arms run the real `alerta.fastpath.create_app` factory in a synchronous Gunicorn worker and share one direct PostgreSQL database with the optional parent indexes. The planner output for each query is included in the result. Keep the exact product commit available in the local Git object database.

Run with the project's Python, privately installed PostgreSQL binaries on the documented paths and a disk-backed temporary directory large enough for the fixture.

```sh
python -m unittest bench.test_adaptive_history_http bench.test_adaptive_history_trial
python bench/adaptive_history_http.py --disposable-local --rows 1000 --pairs 3 > adaptive-http-1k.json
python bench/adaptive_history_http.py --disposable-local --rows 100000 --pairs 6 > adaptive-http-100k.json
```

Each run compares complete response bytes for admin and tenant reads at page sizes 10, 100 and 1000. Sample duration includes the HTTP transfer and ends before client-side decoding. The first fixture gives every finite timestamp a distinct value and preserves the NULL timestamp. The untimed fixture adds repeated occurrence IDs at one timestamp across four parents. It checks two page boundaries against the complete tie group, accepts any legal equal-time order for the shipped query and requires the adaptive parent-ID and ordinal order. Use the separate SQL trial above for index storage and write costs. The HTTP comparison measures one warm, sequential client.

The manual `Fastpath checks` workflow can repeat the 100k HTTP trial on a standard GitHub-hosted Ubuntu runner with six pairs and PostgreSQL 16. Set `adaptive_history_http=true` on the benchmark branch. This selects only the HTTP job. Its log carries the compressed JSON with one `FASTPATH_ADAPTIVE_HTTP_GZIP` prefix per encoded line. [Local HTTP results, limitations and raw samples](results/2026-12-03-adaptive-history-http.md)
