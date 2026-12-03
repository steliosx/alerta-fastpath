# CPU cost of formatting a PostgreSQL history page

On the laptop, the median Python CPU time to construct a 1,000-entry history response fell from 70.45 to 21.90 ms with the request-derived URL prefix. A custom public base URL showed a similar reduction, from 65.95 to 20.90 ms. The PostgreSQL virtual environment used CPython 3.12.16 and had no BSON module installed. The two versions produced identical response bytes for each URL configuration.

| URL configuration | Response bytes | Stock Python CPU | Candidate Python CPU | Stock JSON stage | Candidate JSON stage |
| --- | ---: | ---: | ---: | ---: | ---: |
| Request URL with a path prefix | 566,815 | 70.45 ms | 21.90 ms | 56.04 ms | 9.45 ms |
| Custom public base URL with a path prefix | 573,815 | 65.95 ms | 20.90 ms | 54.94 ms | 9.45 ms |

The parent source already omits the unused history-array column. Its JSON encoder searches for the optional BSON module before handling each timestamp. The fixture had 990 timestamps and ten null times. After warmup, a separate profile of the original response recorded 990 import discovery calls. The candidate recognizes an exact built-in Python datetime first and sends it to the existing Alerta date formatter. Both versions made 1,000 calls to the URL resolver. The experiment measured one PostgreSQL-only installation. The savings on installations that have BSON available require separate measurement.

Each isolated process used already-decoded synthetic database rows and ran the shipped PostgreSQL record mapping, history model, URL generation and Flask JSON provider. The corpus included repeated alert IDs, legacy IDs with URL-sensitive characters, nullable fields, millisecond truncation and timezone-aware timestamps. One warmup preceded three timed pages per process. Two processes per version ran in alternating ABBA order. The reported times are medians of six process-CPU samples per version and URL configuration, with the controller pinned to one core. The profile was collected separately from the timed pages. End-to-end HTTP latency, PostgreSQL query execution, driver decoding and concurrency are separate measurements.

Run from the repository root in its Python environment. The script bounds CPU time per child and uses temporary source exports without starting services.

```sh
.venv/bin/python bench/history_cpu_profile.py \
  --before cb880710ed2f52d8bc55cb03495acf52d803f66c \
  --after 5e6c99290b54c6cfe1d78c49a392026fd789bf09
```

Source revisions, wire hashes, per-stage samples and profile call counts are in the [machine-readable evidence](2026-12-03-history-cpu.json).
