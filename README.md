# Robinhood Chain starter

Five queries for Robinhood Chain (chain ID 4663), the fifth a live stream, built on the [Bitquery API](https://docs.bitquery.io/docs/blockchain/robinhood/). It is one Python file with no packages to install for the queries.

| Command | What it returns | Dataset |
| --- | --- | --- |
| `transfers NVDA` | Latest transfers of a stock token | `realtime` |
| `holders NVDA` | Largest holders, wallets that hold it now, wallets that ever held it | `archive` |
| `trades NVDA` | Latest DEX trades with a USD price | Trading cubes, about 30 days |
| `balance WALLET` | Every token a wallet holds, with stock tokens marked | `combined` |
| `stream NVDA 60` | Live trades over a WebSocket for 60 seconds | live |
| `stats 30` | Daily transactions, wallets and stock token trades | `combined` and Trading cubes |
| `tokens` | Rebuilds `tokens.csv` from the stock token factory | `archive` and `combined` |
| `all NVDA WALLET` | Queries 1 to 4 in a row, five rows each, with the time taken | as above |

The article that walks through the build: [Robinhood Chain for developers](https://bitquery.io/blog/robinhood-chain-developer-guide).

## How it works

```mermaid
flowchart LR
    A[Ticker or address] --> B[tokens.csv<br/>224 factory contracts]
    B --> C[robinhood.py]
    C --> D[GraphQL endpoint<br/>four queries]
    C --> E[WebSocket<br/>live trades]
    D --> F[Terminal]
    E --> F
```

- `robinhood.py` holds every query as a constant at the top of the file. Copy any of them into the [Bitquery IDE](https://ide.bitquery.io).
- `tokens.csv` lists the 224 contracts created by Robinhood's stock token factory, `0x4783c67b63de2b358ac5951a7d41f47a38f3c046`. A ticker such as `NVDA` resolves only through this file, never by name. Nine of the 224 had no transfer in the 30 days before the file was built, so their ticker and name are empty.
- Nothing is written to disk except `tokens.csv`, and only when you run `tokens`.

## Run it

Get an access token from your [Bitquery account](https://account.bitquery.io/user/api_v2/access_tokens).

```bash
export BITQUERY_TOKEN=your_access_token
python3 robinhood.py transfers NVDA
python3 robinhood.py holders NVDA
python3 robinhood.py trades NVDA
python3 robinhood.py balance 0x28c66690ae101a4f07546b07a2ac8eb439b6c245
python3 robinhood.py stats 30
```

The stream needs one package:

```bash
pip install -r requirements.txt
python3 robinhood.py stream NVDA 60
```

Pass a contract address instead of a ticker for any token that is not a Robinhood stock token:

```bash
python3 robinhood.py trades 0x0bd7d308f8e1639fab988df18a8011f41eacad73
```

A run on 17 December 2026 is in [sample-output.txt](sample-output.txt).

## Network values

| Item | Value |
| --- | --- |
| Chain ID | 4663 |
| Gas token | ETH |
| Bitquery network name | `robinhood` in the EVM cubes, `bid:robinhood` in the Trading cubes |
| Stock token factory | `0x4783c67b63de2b358ac5951a7d41f47a38f3c046` |
| USDG | `0x5fc5360d0400a0fd4f2af552add042d716f1d168` |
| WETH | `0x0bd7d308f8e1639fab988df18a8011f41eacad73` |
| Uniswap v4 PoolManager | `0x8366a39cc670b4001a1121b8f6a443a643e40951` |
| Uniswap v3 factory | `0x1f7d7550b1b028f7571e69a784071f0205fd2efa` |
| Aerodrome Slipstream factory | `0xc63d7338c178e805c544b8f897066bd3bbcbe136` |

## Limits

- `realtime` holds the last few days of the chain. On 17 December 2026 it started on 13 December.
- The Trading cubes hold about 30 days of trades.
- `holders`, `balance`, `stats` and `tokens` read `archive` or `combined`, which need a history add-on. See the [pricing page](https://bitquery.io/pricing).
- `trades` and `stream` show trades where the token is the base side of the pair.
- Amounts are token units. One stock token is not always one share.
- The stream stops after the number of seconds you pass. It does not reconnect.

## Cost

Each query is one API call. `stats` makes three calls and `tokens` makes two. A real-time call costs 5 points, so `transfers` and `trades` together cost 10 points.
