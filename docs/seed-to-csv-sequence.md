# Seed Address to CSV Files — Sequence Diagram

This document illustrates the end-to-end data flow in `Data-pipeline`, from discovering and verifying licit TRON seed addresses (`pipeline fetch-seeds`) through iterative crawling, breadth-first hop expansion, and durable writes to the five canonical CSV files (`pipeline run`).

## Sequence Diagram

```mermaid
sequenceDiagram
    autonumber
    actor User
    participant CLI as pipeline.cli
    participant Seeds as seeds (discover / verify)
    participant API as TronGridClient & TronScan
    participant Runner as Runner (run_forever / run_once)
    participant Crawler as CrawlerWorker
    participant Expander as ExpanderWorker
    participant Store as CSVStore
    participant CSV as 5 CSV Files on Disk

    Note over User,CSV: Phase 1 — Seed Discovery, Verification & Registration (pipeline fetch-seeds)
    User->>CLI: pipeline fetch-seeds
    CLI->>Store: CSVStore(csv_dir)
    Store->>CSV: _init_file() writes missing headers & load() rebuilds state
    CLI->>API: wait_for_api(client)
    CLI->>Seeds: fetch_licit_seeds(client, seed_count)
    Seeds->>Seeds: load_local_blacklist(blacklist_paths)
    loop until verified seeds == target
        Seeds->>API: discover_candidates() -> GET /v1/contracts/{USDT}/events
        API-->>Seeds: confirmed Transfer events (from / to addresses)
        par verify_licit() per candidate
            Seeds->>Seeds: reject if in local blacklist
            Seeds->>API: is_banned_on_tether() -> call_is_blacklisted(addr)
            Seeds->>API: is_flagged_on_tronscan() -> GET /api/accountv2
        end
    end
    Seeds-->>CLI: verified seed rows (label="0")
    CLI->>Store: insert_seeds(seeds)
    loop for each verified seed address
        Store->>CSV: append placeholder row -> accounts.csv (fsync)
        Store->>CSV: append hop_level=0, synced=FALSE, expanded=FALSE -> pipeline_crawl_state.csv (fsync)
        Store->>CSV: append seed row (label="0") -> seed_wallets.csv (fsync)
    end

    Note over User,CSV: Phase 2 — Iterative Crawl & BFS Hop Expansion (pipeline run)
    User->>CLI: pipeline run
    CLI->>Runner: Runner(store, client, settings).run_forever()

    loop while not is_complete(store.get_metrics())
        Runner->>Crawler: run_batch()
        Crawler->>Store: claim_crawl_batch(batch_size)
        Store-->>Crawler: unsynced rows ordered by (hop_level, created_at, address)

        par _fetch_wallet(address) for claimed batch
            Crawler->>API: get_account() -> GET /v1/accounts/{addr}
            Crawler->>API: get_trx_transactions() -> GET /v1/accounts/{addr}/transactions
            Crawler->>API: get_trc20_transfers() -> GET /v1/accounts/{addr}/transactions/trc20
        end
        API-->>Crawler: raw account, TRX txs, TRC20 transfers
        Crawler->>Crawler: _normalize() & _detect_supernodes()

        Crawler->>Store: upsert_crawled_data(accounts, tx_rows, synced, supernodes)
        Store->>CSV: append updated accounts -> accounts.csv (fsync)
        Store->>CSV: append new unique txs -> transactions.csv (fsync, record byte offsets)
        Store->>CSV: append synced=TRUE / is_supernode -> pipeline_crawl_state.csv (fsync)

        Runner->>Expander: run_batch()
        Expander->>Store: claim_expand_batch(batch_size)
        Store-->>Expander: synced & unexpanded rows (plus eligible roots)

        loop min-heap BFS (skip if is_supernode or level >= hop_depth)
            Expander->>Store: get_wallet_transactions(address)
            Store->>CSV: seek via tx_offsets & read rows from transactions.csv
            CSV-->>Expander: wallet transactions
            Expander->>Expander: _collect_counterparties() -> FORWARD / BACKWARD hops (level + 1)
        end

        Expander->>Store: add_expansion_results(new_accounts, frontier, new_hops, expanded)
        Store->>CSV: append newly discovered accounts -> accounts.csv (fsync)
        Store->>CSV: append unique edges (hop_id, hop_level) -> wallet_hops.csv (fsync)
        Store->>CSV: append new/shorter frontier nodes (synced=FALSE) -> pipeline_crawl_state.csv (fsync)
        Store->>CSV: append parent rows with expanded=TRUE -> pipeline_crawl_state.csv (fsync)

        opt sync_every != 0 / _appended_since_compact > factor * live_rows
            Runner->>Store: compact_if_needed()
            Store->>CSV: atomic snapshot replace (.tmp -> os.replace) for accounts.csv & pipeline_crawl_state.csv
        end
    end
```

## CSV Files Written

| CSV File | Written By (`CSVStore` method) | Columns (`pipeline/storage/schema.py`) |
| --- | --- | --- |
| `seed_wallets.csv` | `insert_seeds()` | `wallet_address`, `hex_address`, `transaction_id`, `source_name`, `label`, `created_at` |
| `accounts.csv` | `insert_seeds()`, `upsert_crawled_data()`, `add_expansion_results()`, `compact()` | `address`, `hex_address`, `first_seen_timestamp`, `last_seen_timestamp`, `created_date`, `created_at` |
| `transactions.csv` | `upsert_crawled_data()` | `tx_hash`, `block_number`, `block_timestamp`, `from_address`, `to_address`, `token_symbol`, `contract_address`, `amount`, `fee_trx`, `created_at` |
| `wallet_hops.csv` | `add_expansion_results()` | `hop_id`, `wallet_address`, `seed_address`, `parent_address`, `via_tx_hash`, `hop_level`, `direction`, `discovered_at` |
| `pipeline_crawl_state.csv` | `insert_seeds()`, `upsert_crawled_data()`, `add_expansion_results()`, `compact()` | `address`, `seed_address`, `hop_level`, `synced`, `expanded`, `is_supernode`, `created_at`, `updated_at` |

## Key Source Files

- CLI entry points: [`pipeline/cli.py`](../pipeline/cli.py)
- Seed discovery & verification: [`pipeline/seeds/discover.py`](../pipeline/seeds/discover.py), [`pipeline/seeds/verify.py`](../pipeline/seeds/verify.py), [`pipeline/seeds/blacklist.py`](../pipeline/seeds/blacklist.py)
- Orchestration loop: [`pipeline/orchestrate/runner.py`](../pipeline/orchestrate/runner.py)
- Crawl & expansion workers: [`pipeline/crawl/crawler.py`](../pipeline/crawl/crawler.py), [`pipeline/crawl/expander.py`](../pipeline/crawl/expander.py)
- TronGrid client: [`pipeline/api/client.py`](../pipeline/api/client.py)
- Append-only CSV storage & schema: [`pipeline/storage/csv_store.py`](../pipeline/storage/csv_store.py), [`pipeline/storage/schema.py`](../pipeline/storage/schema.py)
