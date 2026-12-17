# Pipeline Workflow — Sequence Diagrams

End-to-end workflow from `seed_wallets.csv` (`hop = 0`) through `CrawlerWorker`, `TronGrid API`, `ExpanderWorker`, and the five files in the Local CSV Store.

## High-Level Overview (Concept)

```mermaid
sequenceDiagram
    autonumber
    participant Queue as Crawl Queue
    participant Crawler as Crawler
    participant API as TronGrid API
    participant Store as CSV Store
    participant Expander as Expander

    Note over Queue: Start with seed wallets (Hop 0)

    loop Repeat until Hop 5 is complete
        Queue->>Crawler: Pick next wallets to crawl
        Crawler->>API: Fetch account & transfer history
        API-->>Crawler: Account + TRX / USDT transfers
        Crawler->>Store: Save accounts & transactions
        Crawler-->>Queue: Mark wallets as synced

        Queue->>Expander: Pick synced wallets
        Store-->>Expander: Read their transfer counterparties
        Expander->>Store: Save wallet-to-wallet hop links
        Expander->>Queue: Queue newly found wallets (Hop + 1)
        Note over Expander: Skip high-volume hubs (supernodes) & Hop 5
    end
```

1. **Start:** Load verified seed wallets (`Hop 0`) into the crawl queue.
2. **Crawl:** Fetch each wallet's account and transfer history from TronGrid and save them to CSV files.
3. **Expand:** Read transfer counterparties, record wallet-to-wallet hop links, and enqueue new wallets (`Hop + 1`) up to 5 hops while skipping supernodes.

---

## Detailed Workflow

```mermaid
sequenceDiagram
    autonumber
    participant Seeds as seed_wallets.csv
    participant State as pipeline_crawl_state.csv
    participant Crawler as CrawlerWorker
    box rgba(246, 202, 146, 0.25) TronGrid API
        participant API as TronGrid API
    end
    box rgba(130, 196, 189, 0.25) Local CSV Store
        participant Accounts as accounts.csv
        participant Txs as transactions.csv
        participant Hops as wallet_hops.csv
    end
    participant Expander as ExpanderWorker

    Note over Seeds: hop = 0
    Seeds->>State: initial seeds (synced=false, expanded=false, supernode=false)
    Note over State: 1 row / address · synced · expanded · supernode

    loop until all addresses are synced & expanded
        %% Crawl step
        State->>Crawler: claim <= 5 (synced=false)
        Note over API: key pool · 3 retries · 429 cooldown
        par Fetch 3 endpoints per wallet
            Crawler->>API: GET /v1/accounts/{addr}
            API-->>Crawler: account info
        and
            Crawler->>API: GET /v1/accounts/{addr}/transactions
            API-->>Crawler: TRX transactions
        and
            Crawler->>API: GET /v1/accounts/{addr}/transactions/trc20
            API-->>Crawler: TRC20 transfers
        end

        Note over Crawler: dedup tx_hash · >= 50 txs -> supernode
        Crawler->>Accounts: write account rows
        Crawler->>Txs: write deduplicated transactions

        alt all 3 endpoints OK
            Crawler-->>State: synced=true (+ supernode flag)
        else any endpoint failed
            Crawler-->>State: partial save on fail (synced=false)
        end

        %% Expand step
        State->>Expander: claim <= 5 (synced=true, expanded=false)

        alt hop_level < 5 and not supernode
            Expander->>Txs: read from & to addresses
            Txs-->>Expander: counterparties
            Expander->>Hops: write hop links
            Expander->>Accounts: add new wallet accounts
            Expander->>State: enqueue new wallets (flags=false) · mark expanded=true
        else skip hop 5 or supernode
            Expander->>State: mark expanded=true
        end
    end
```

## CSV Files Summary

| CSV File | Role | Columns (`pipeline/storage/schema.py`) |
| --- | --- | --- |
| `seed_wallets.csv` | Initial `hop = 0` seed addresses (`label = 0`) | `wallet_address`, `hex_address`, `transaction_id`, `source_name`, `label`, `created_at` |
| `pipeline_crawl_state.csv` | Frontier queue & flags (`1 row / address`) | `address`, `seed_address`, `hop_level`, `synced`, `expanded`, `is_supernode`, `created_at`, `updated_at` |
| `accounts.csv` | Account metadata from `/v1/accounts/{addr}` | `address`, `hex_address`, `first_seen_timestamp`, `last_seen_timestamp`, `created_date`, `created_at` |
| `transactions.csv` | Deduplicated TRX & TRC20 transfers (`tx_hash`) | `tx_hash`, `block_number`, `block_timestamp`, `from_address`, `to_address`, `token_symbol`, `contract_address`, `amount`, `fee_trx`, `created_at` |
| `wallet_hops.csv` | Discovered hop links (`hop_level + 1`) | `hop_id`, `wallet_address`, `seed_address`, `parent_address`, `via_tx_hash`, `hop_level`, `direction`, `discovered_at` |
