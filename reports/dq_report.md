# Data Quality Report / 数据质量报告

| check | layer | severity | status | observed |
|---|---|---|---|---|
| row_accounting | bronze→silver | error | ✅ | bronze=3,605,262 vs silver+dups+bots=3,605,262 |
| event_id_unique | silver | error | ✅ | rows=2,967,333 distinct=2,967,333 |
| no_null_keys | silver | error | ✅ | null-key rows=0 |
| ts_in_window | silver | error | ✅ | range=[2026-05-01, 2026-06-29] |
| session_gap_rule | silver | error | ✅ | violations=0 |
| funnel_monotonic | gold | error | ✅ | non-monotone days=0 |
| gmv_reconciles | silver↔gold | error | ✅ | orders=4,328,210.74 kpis=4,328,210.74 |
| product_fk | silver | error | ✅ | orphan refs=0 |
| cvr_band | gold | warn | ✅ | cvr=0.0300 |
