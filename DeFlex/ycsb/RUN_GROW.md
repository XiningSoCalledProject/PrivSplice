# Growing database (inserts), single machine

    cmake --build build-ycsb -j
    tmux new -s grow 'bash ~/DeFlex/ycsb/scripts/run_grow_1node.sh; bash'

Defaults: 1M -> 16M records, insert ratio 1.0 0.9 0.8 0.7 0.6 (rest reads), theta 0.99,
E = 4 initial shards, G = 3 vertical steps (C_max = 8 C_0), alpha 0.4, alpha_grow 0.22,
init fill 0.5, settle_ex 1536.  Results: `~/ycsb_data/grow_1node/` (`*_summary.csv`,
`*_timeline.csv`, `logs/`).  Subsets: `SYSTEMS="deflex dporam_resize" IPS="1.0" bash ...`.

## Growth rules (all counter-driven: total / lineage record counts, never shard occupancy)

| system | while C_t < C_max | at C_max |
|---|---|---|
| deflex (Ring ORAM) | every VRO has N_V >= alpha_grow·|V|·C_t: GROW to every SP (one more leaf level), then `settle_ex` settling EvictPaths per eviction window over all leaves (rev order), release => C_t doubles | IOO activation + VRO merge with snapshot sweep |
| deflex_ioo | – | IOOs only (ablation) |
| dporam_resize (Path ORAM, 1 thread) | N >= alpha_grow·S·C_t: every shard one more level, C_t doubles at once | run stops (`--stop-at-max 1`) |
| dporam_repart | – | repartition only |

If DeFlex's headroom drops below q_max while a step is still settling, the remaining
settling evictions run at once and the step is released ("catch-ups" in the log /
`grow_catchups_or_reparts` column).  Many catch-ups => raise `SETTLE_EX` or lower
`ALPHA_GROW` (no-wait condition: (alpha - alpha_grow)·K·C >= inserts per window · ceil(L_new / settle_ex)).

## Flags

    --grow-max G   --alpha-grow a_g   --settle-ex e_x      (ycsb_deflex, both systems)
    YcsbOfficialTrace <records> <ops> <readprop> zipfian <theta> <out.trc> <insertprop>

Timeline columns: second, completed, inserts, lat_mean/p50/p99/max, shards, keys, grow_g,
capacity, growing (settling), max_epoch_ms (longest epoch = stall), cpu_s (process CPU s).
DP-ORAM repartitioning runs in-process only (not over `--sp-nodes`).
