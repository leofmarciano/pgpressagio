# RTT to the Supabase session pooler from each us-west-2 AZ (2026-12-05 ~01:20–01:35 UTC)

The Supabase session pooler of us-west-2 (port 5432), measured from probe VMs (t4g.nano;
us-west-2a from the gate VM). `tcp_connect` = Python `socket.create_connection` (includes the
DNS lookup), 30 samples; `select 1` = `psql` `\timing` of `SELECT 1;` in one TLS session through
the pooler to the database (50 samples). Two passes per AZ.

| AZ | tcp connect median / min ms | `SELECT 1` median / min ms |
|---|---|---|
| us-west-2a | 2.37 / 2.10; 2.35 / 2.11 | 1.95 / 1.63; 1.62 / 1.49 |
| us-west-2b | 2.99 / 1.99; 2.97 / 1.99 | 1.60 / 1.21; 2.20 / 2.01 |
| **us-west-2c** | 2.78 / 2.12; 2.61 / 2.04 | **0.69 / 0.58; 0.81 / 0.63** |
| us-west-2d | 2.77 / 2.36; 2.74 / 2.36 | 1.43 / 1.26; 1.35 / 1.19 |

The Supabase phase runs in **us-west-2c** (lowest SQL round trip: the database, not only the
pooler, is closest there).
