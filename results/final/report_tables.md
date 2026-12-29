# Final results — mean ± 95 % CI over 5 seeds, 120 s runs, first 20 s discarded

## Scale: MQTT path vs direct Kafka producer (6 partitions, JSON, at-least-once)

| path | devices | p50 e2e (ms) | p95 e2e (ms) | p99 e2e (ms) | throughput msg/s | lag mean (records) | lost % | offered msg/s | offered kbps | samples / run |
|---|---|---|---|---|---|---|---|---|---|---|
| direct | 100 | 135 ± 7 | 240 ± 29 | 380 ± 251 | 67.4 ± 0.3 | 157 ± 25 | 0.000 ± 0.000 | 67.4 ± 0.3 | 79.1 ± 0.3 | 6418 ± 28 |
| direct | 300 | 133 ± 5 | 232 ± 22 | 333 ± 279 | 200.3 ± 0.4 | 497 ± 98 | 0.000 ± 0.000 | 200.5 ± 0.4 | 235.1 ± 0.5 | 19089 ± 43 |
| direct | 1000 | 144 ± 10 | 445 ± 553 | 788 ± 905 | 665.0 ± 1.3 | 1749 ± 343 | 0.000 ± 0.000 | 666.0 ± 1.7 | 781.0 ± 2.0 | 63834 ± 1041 |
| mqtt | 100 | 210 ± 19 | 657 ± 604 | 1164 ± 1408 | 62.9 ± 0.3 | 160 ± 28 | 0.000 ± 0.000 | 63.0 ± 0.3 | 64.3 ± 0.3 | 5991 ± 29 |
| mqtt | 300 | 208 ± 10 | 376 ± 120 | 540 ± 306 | 187.3 ± 0.4 | 500 ± 59 | 0.000 ± 0.000 | 187.7 ± 0.4 | 191.5 ± 0.4 | 17844 ± 42 |
| mqtt | 1000 | 201 ± 7 | 328 ± 41 | 611 ± 542 | 611.5 ± 31.7 | 1583 ± 230 | 0.000 ± 0.000 | 612.7 ± 31.4 | 625.3 ± 32.0 | 58523 ± 3205 |


## Latency budget (mean per segment, ms)

| path | devices | device → bridge | bridge → Kafka | device → Kafka | Kafka → consumer | consumer → InfluxDB | end-to-end |
|---|---|---|---|---|---|---|---|
| direct | 100 | n/a | n/a | 21 ± 0 | 108 ± 6 | 10 ± 8 | 139 ± 14 |
| direct | 300 | n/a | n/a | 21 ± 0 | 107 ± 5 | 8 ± 9 | 136 ± 14 |
| direct | 1000 | n/a | n/a | 22 ± 0 | 124 ± 35 | 23 ± 26 | 169 ± 61 |
| mqtt | 100 | 47 ± 5 | 46 ± 1 | n/a | 128 ± 41 | 32 ± 46 | 254 ± 92 |
| mqtt | 300 | 49 ± 1 | 44 ± 0 | n/a | 111 ± 10 | 13 ± 14 | 217 ± 24 |
| mqtt | 1000 | 47 ± 12 | 42 ± 4 | n/a | 119 ± 23 | 13 ± 12 | 221 ± 41 |


## Partitions (MQTT path, 1000 devices)

| partitions | p50 e2e (ms) | p95 e2e (ms) | p99 e2e (ms) | lag mean (records) | offered msg/s | offered kbps | samples / run |
|---|---|---|---|---|---|---|---|
| 3 | 202 ± 15 | 436 ± 366 | 1025 ± 1803 | 1732 ± 184 | 623.8 ± 0.6 | 636.6 ± 0.7 | 59340 ± 73 |
| 6 | 201 ± 7 | 328 ± 41 | 611 ± 542 | 1583 ± 230 | 612.7 ± 31.4 | 625.3 ± 32.0 | 58523 ± 3205 |
| 12 | 215 ± 35 | 578 ± 724 | 1053 ± 1399 | 1628 ± 240 | 619.0 ± 13.6 | 631.7 ± 13.8 | 60172 ± 1647 |


## Serialization (MQTT path, 1000 devices, 6 partitions)

| format | Kafka value (B/msg) | on the wire (B/msg) | p50 e2e (ms) | p95 e2e (ms) | p99 e2e (ms) | offered msg/s | offered kbps | samples / run |
|---|---|---|---|---|---|---|---|---|
| json | 160.3 ± 0.0 | 382.9 ± 1.1 | 201 ± 7 | 328 ± 41 | 611 ± 542 | 612.7 ± 31.4 | 625.3 ± 32.0 | 58523 ± 3205 |
| avro | 51.0 ± 0.0 | 270.4 ± 1.3 | 204 ± 15 | 405 ± 267 | 666 ± 522 | 624.0 ± 0.7 | 636.8 ± 0.7 | 59359 ± 65 |


## Fault injection (MQTT path, 300 devices, kafka2 stopped at t = 60 s for 10 s)

| semantics | lost in fault window % | duplicated in fault window % | recovery time (s) | p95 e2e (ms) | lag mean (records) | offered msg/s | offered kbps | samples / run |
|---|---|---|---|---|---|---|---|---|
| at-most-once | 0.078 ± 0.080 | 0.000 ± 0.000 | 2.3 ± 2.0 | 4438 ± 788 | 514 ± 58 | 187.6 ± 0.5 | 191.5 ± 0.5 | 17832 ± 46 |
| at-least-once | 0.000 ± 0.000 | 0.000 ± 0.000 | 7.8 ± 4.3 | 7216 ± 3460 | 534 ± 74 | 187.6 ± 0.4 | 191.5 ± 0.4 | 17843 ± 36 |
| exactly-once | 0.000 ± 0.000 | 0.000 ± 0.000 | 8.0 ± 3.9 (n=4) | 8494 ± 992 | 928 ± 92 | 187.6 ± 0.5 | 191.5 ± 0.5 | 18045 ± 542 |


## Scalability and sustained throughput

- mqtt: largest tested device count with mean p95 ≤ 2 s = 1000 (limit not reached in the tested range); throughput at that scale 611.5 ± 31.7 msg/s, lag growth -2.46 ± 6.74 records/s.

- direct: largest tested device count with mean p95 ≤ 2 s = 1000 (limit not reached in the tested range); throughput at that scale 665.0 ± 1.3 msg/s, lag growth -1.38 ± 5.91 records/s.
