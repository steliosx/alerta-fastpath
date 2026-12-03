# Three ways to see the same ACK benchmark

An operator acknowledges an alert, then reads it back to confirm the change. These three animations show the time by which 95% of completed acknowledgments finished, from the scheduled request to the confirmed readback. Both runners used 200,000 alerts and 96 scheduled operations per second. Each ran both builds for 35 minutes apiece, in opposite orders.

| Runner | Tuned Alerta 9.1.0 | Fastpath pilot |
| --- | ---: | ---: |
| Alerta ran first | 418.5 ms | 13.5 ms |
| Fastpath ran first | 407.1 ms | 24.8 ms |

The animations slow down playback so the measurements are easy to see. At this fixed load, Fastpath completed 99.97% of scheduled operations and tuned Alerta completed 76.30%. [Benchmark and raw results](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/2026-12-03-sustained-stock-desk.md)

## Whiteboard sketch

A marker draws the bars on a shared ruler. Crosshatching identifies tuned Alerta and solid ink identifies Fastpath, so the two are distinguishable in black and white.

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="./images/styles/whiteboard.png">
  <img src="./images/styles/whiteboard.gif" alt="Black-and-white, hand-drawn comparison of confirmed ACK p95. Across the two runners Fastpath took 13.5 and 24.8 ms, and tuned Alerta took 418.5 and 407.1 ms." width="800">
</picture>

[Open animation](images/styles/whiteboard.gif) · [Still image](images/styles/whiteboard.png)

## Terminal readout

A phosphor-green clock counts up from 0 to 450 ms. Each reading receives a check mark when the clock reaches its measured p95.

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="./images/styles/terminal.png">
  <img src="./images/styles/terminal.gif" alt="Terminal-style readout of the same measured p95s for both runners. The table above provides the four values in milliseconds." width="800">
</picture>

[Open animation](images/styles/terminal.gif) · [Still image](images/styles/terminal.png)

## Editorial poster

Two dials sweep together on a 0–450 ms scale. Cobalt and black arcs show how far each build travels on that scale, with the exact milliseconds printed beneath each dial.

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="./images/styles/editorial.png">
  <img src="./images/styles/editorial.gif" alt="Editorial data poster comparing tuned Alerta and Fastpath on both runners. Each view uses the same four measured p95 values." width="800">
</picture>

[Open animation](images/styles/editorial.gif) · [Still image](images/styles/editorial.png)
