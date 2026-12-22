| scenario | requests | API error rate | API p95 (ms) | API p99 (ms) | orders finished | end-to-end p95 (ms) | paid but reported failed / dup payments | drained at (s) | peak lag |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| after-baseline | 6000 | 0.0% | 2.3 | 4.1 | 6000 / 6000 | 273.1 | 0 | 61.031 | 23 |
| after-notification-down | 15000 | 0.0% | 2 | 3.3 | 15000 / 15000 | 60904.5 | 0 | 171.08 | 11887 |
| after-notification-slow | 15000 | 0.0% | 2 | 3.7 | 15000 / 15000 | 58160 | 0 | 165.067 | 11620 |
| after-payment-down | 15000 | 0.0% | 1.9 | 3.9 | 15000 / 15000 | 57782.4 | 0 | 172.082 | 6060 |
| after-payment-errors | 15000 | 0.0% | 1.9 | 3.6 | 15000 / 15000 | 135737 | 0 | 186.518 | 1977 |
| before-baseline | 6000 | 0.0% | 56.5 | 60.5 | 6000 / 6000 | 56.5 | 0 | – | – |
| before-notification-down | 15000 | 40.4% | 57.9 | 72.6 | 8938 / 15000 | 57.9 | 6062 | – | – |
| before-notification-slow | 15000 | 0.0% | 2055.7 | 2058.5 | 15000 / 15000 | 2055.7 | 0 | – | – |
| before-payment-down | 15000 | 40.3% | 56.2 | 59.9 | 8956 / 15000 | 56.2 | 2 | – | – |
| before-payment-errors | 15000 | 40.0% | 56.7 | 59.7 | 9000 / 15000 | 56.7 | 0 | – | – |
