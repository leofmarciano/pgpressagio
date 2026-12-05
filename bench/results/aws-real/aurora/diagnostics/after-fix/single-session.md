| path | protocol | key set | QPS (1 thread) | latency avg ms | p95 ms |
|---|---|---|---|---|---|
| direct | simple | hot (ids 1..1000) | 10559.12 | 0.09 | 0.11 |
| direct | simple | cold (ids 1..10000000) | 8737.85 | 0.11 | 0.14 |
| direct | prepared | hot (ids 1..1000) | 14343.65 | 0.07 | 0.08 |
| direct | prepared | cold (ids 1..10000000) | 11854.41 | 0.08 | 0.10 |
| Gate | simple | hot (ids 1..1000) | 5590.37 | 0.18 | 0.22 |
| Gate | simple | cold (ids 1..10000000) | 2515.74 | 0.40 | 1.25 |
| Gate | prepared | hot (ids 1..1000) | 6300.17 | 0.16 | 0.20 |
| Gate | prepared | cold (ids 1..10000000) | 2972.82 | 0.34 | 1.14 |
| Edge (from the load VM) | simple | hot (ids 1..1000) | 19811.25 | 0.05 | 0.06 |
| Edge (from the load VM) | simple | cold (ids 1..10000000) | 2227.44 | 0.45 | 1.34 |
| Edge (from the load VM) | prepared | hot (ids 1..1000) | 20010.58 | 0.05 | 0.06 |
| Edge (from the load VM) | prepared | cold (ids 1..10000000) | 2642.01 | 0.38 | 1.21 |
