#!/usr/bin/env python3
"""Robinhood Chain starter: five queries on the Bitquery API. The fifth is a live stream.

    export BITQUERY_TOKEN=...            # https://account.bitquery.io/user/api_v2/access_tokens
    python3 robinhood.py transfers NVDA  # 1. latest transfers of a stock token
    python3 robinhood.py holders NVDA    # 2. largest holders and holder counts
    python3 robinhood.py trades NVDA     # 3. latest DEX trades with USD prices
    python3 robinhood.py balance WALLET  # 4. every token a wallet holds
    python3 robinhood.py stream NVDA 60  # 5. live trades for 60 seconds
    python3 robinhood.py stats 30        # daily transactions, wallets and stock token trades
    python3 robinhood.py tokens          # rebuild tokens.csv from the stock token factory
    python3 robinhood.py all NVDA WALLET # queries 1 to 4 in a row, five rows each, with the time taken

A token is a ticker from tokens.csv (NVDA) or a contract address (0x...).
The queries need no packages. The stream needs `pip install websockets`.
"""
import asyncio, csv, json, os, re, statistics, sys, time, urllib.error, urllib.request
from datetime import datetime, timedelta, timezone

API = "https://streaming.bitquery.io/graphql"
STREAM = "wss://streaming.bitquery.io/graphql?token="
HERE = os.path.dirname(os.path.abspath(__file__))
TOKENS_FILE = os.path.join(HERE, "tokens.csv")
ADDRESS = re.compile(r"^0x[0-9a-fA-F]{40}$")

# Robinhood Chain: chain ID 4663, gas paid in ETH. In Bitquery it is `network: robinhood`
# in the EVM cubes and `bid:robinhood` in the Trading cubes.
CHAIN_ID = 4663
CONTRACTS = {
    "stock token factory": "0x4783c67b63de2b358ac5951a7d41f47a38f3c046",
    "USDG": "0x5fc5360d0400a0fd4f2af552add042d716f1d168",
    "WETH": "0x0bd7d308f8e1639fab988df18a8011f41eacad73",
    "Uniswap v4 PoolManager": "0x8366a39cc670b4001a1121b8f6a443a643e40951",
    "Uniswap v3 factory": "0x1f7d7550b1b028f7571e69a784071f0205fd2efa",
    "Aerodrome Slipstream factory": "0xc63d7338c178e805c544b8f897066bd3bbcbe136",
}
FACTORY = CONTRACTS["stock token factory"]

# 1. Latest transfers of one token. `realtime` holds the last few days.
TRANSFERS = """
query ($token: String!, $count: Int!) {
  EVM(network: robinhood, dataset: realtime) {
    Transfers(
      where: {Transfer: {Currency: {SmartContract: {is: $token}}, Success: true}}
      orderBy: {descending: Block_Time}
      limit: {count: $count}
    ) {
      Block { Time Number }
      Transaction { Hash }
      Transfer { Amount AmountInUSD Sender Receiver Currency { Symbol Name } }
    }
  }
}"""

# 2. Largest holders, plus two counts: wallets that hold the token now and wallets that ever held it.
HOLDERS = """
query ($token: String!, $count: Int!) {
  EVM(network: robinhood, dataset: archive) {
    top: Holders(
      where: {Currency: {SmartContract: {is: $token}}, Balance: {Amount: {gt: "0"}}}
      orderBy: {descending: Balance_Amount}
      limit: {count: $count}
    ) {
      Holder { Address }
      Balance { Amount LastChangeTime UpdateCount }
    }
    now: Holders(
      where: {Currency: {SmartContract: {is: $token}}, Balance: {Amount: {gt: "0"}}}
    ) { holders: count supply: sum(of: Balance_Amount) }
    ever: Holders(
      where: {Currency: {SmartContract: {is: $token}}}
    ) { holders: count }
  }
}"""

# 3. Latest DEX trades of one token, priced in USD. The Trading cubes keep about 30 days.
TRADES = """
query ($token: String!, $count: Int!) {
  Trading {
    Trades(
      where: {Pair: {Market: {NetworkBid: {is: "bid:robinhood"}}, Token: {Address: {is: $token}}}}
      orderBy: {descending: Block_Time}
      limit: {count: $count}
    ) {
      Block { Time }
      Side
      PriceInUsd
      Amounts { Base Quote }
      AmountsInUsd { Base }
      Trader { Address }
      Pair { Token { Symbol } QuoteToken { Symbol Address } Market { Protocol Program } }
      TransactionHeader { Hash }
    }
  }
}"""

# 4. Every token a wallet holds. `combined` reads the wallet's full history.
BALANCE = """
query ($wallet: String!) {
  EVM(network: robinhood, dataset: combined) {
    Balances(
      where: {Balance: {Address: {is: $wallet}}}
      orderBy: {descending: Balance_Amount}
      limit: {count: 500}
    ) {
      Currency { Symbol Name SmartContract Native }
      Balance { Amount(selectWhere: {gt: "0"}) }
    }
  }
}"""

# 5. The same trades as query 3, pushed as they happen.
LIVE_TRADES = """
subscription ($token: String!) {
  Trading {
    Trades(
      where: {Pair: {Market: {NetworkBid: {is: "bid:robinhood"}}, Token: {Address: {is: $token}}}}
    ) {
      Block { Time }
      Side
      PriceInUsd
      Amounts { Base }
      AmountsInUsd { Base }
      Trader { Address }
      Pair { Token { Symbol } QuoteToken { Symbol } Market { Protocol } }
      TransactionHeader { Hash }
    }
  }
}"""

# Every contract the stock token factory created.
FACTORY_TOKENS = """
query ($factory: String!) {
  EVM(network: robinhood, dataset: archive) {
    Calls(
      where: {Call: {Create: true, From: {is: $factory}}}
      orderBy: {ascending: Block_Time}
      limit: {count: 2000}
    ) {
      Block { Time }
      Call { To }
    }
  }
}"""

# Names and tickers for a list of token contracts, read from their transfers.
TOKEN_NAMES = """
query ($tokens: [String!], $since: String!, $till: String!) {
  EVM(network: robinhood, dataset: combined) {
    Transfers(
      where: {Block: {Date: {since: $since, till: $till}}, Transfer: {Currency: {SmartContract: {in: $tokens}}}}
      orderBy: {descendingByField: "transfers"}
      limit: {count: 2000}
    ) {
      Transfer { Currency { SmartContract Symbol Name } }
      transfers: count
    }
  }
}"""

# One row per day: transactions and the wallets that sent them.
DAILY_TRANSACTIONS = """
query ($since: String!, $till: String!) {
  EVM(network: robinhood, dataset: combined) {
    Transactions(
      where: {Block: {Date: {since: $since, till: $till}}}
      orderBy: {ascending: Block_Date}
      limit: {count: 100}
    ) {
      Block { Date }
      transactions: count
      wallets: uniq(of: Transaction_From)
    }
  }
}"""

# The same window as one row, so a wallet active on ten days counts once.
WINDOW_TRANSACTIONS = """
query ($since: String!, $till: String!) {
  EVM(network: robinhood, dataset: combined) {
    Transactions(where: {Block: {Date: {since: $since, till: $till}}}) {
      transactions: count
      wallets: uniq(of: Transaction_From)
    }
  }
}"""

# DEX trades of the stock tokens, one row per token.
STOCK_TRADES = """
query ($tokens: [String!], $since: DateTime!, $before: DateTime!) {
  Trading {
    Trades(
      where: {
        Pair: {Market: {NetworkBid: {is: "bid:robinhood"}}, Token: {Address: {in: $tokens}}}
        Block: {Time: {since: $since, before: $before}}
      }
      orderBy: {descendingByField: "usd"}
      limit: {count: 1000}
    ) {
      Pair { Token { Address } }
      trades: count
      usd: sum(of: AmountsInUsd_Base)
      traders: uniq(of: Trader_Address)
    }
  }
}"""


def access_token():
    value = os.environ.get("BITQUERY_TOKEN", "").strip()
    if not value:
        sys.exit("Set BITQUERY_TOKEN first: export BITQUERY_TOKEN=your_access_token")
    return value


def call(query, variables=None, timeout=60):
    """One GraphQL call. Returns (data, seconds)."""
    body = json.dumps({"query": query, "variables": variables or {}}).encode()
    request = urllib.request.Request(API, data=body, headers={
        "Content-Type": "application/json", "Authorization": "Bearer " + access_token()})
    started = time.time()
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            reply = json.loads(response.read())
    except urllib.error.HTTPError as error:
        sys.exit("API returned HTTP %s: %s" % (error.code, error.read().decode()[:300]))
    if reply.get("errors"):
        sys.exit("API error: " + json.dumps(reply["errors"])[:400])
    return reply["data"], time.time() - started


def load_tokens():
    """tokens.csv: the contracts the stock token factory created."""
    if not os.path.exists(TOKENS_FILE):
        return []
    with open(TOKENS_FILE, newline="") as handle:
        return list(csv.DictReader(handle))


def resolve(text):
    """Turn NVDA or 0x... into (address, label). A ticker only resolves through tokens.csv."""
    if ADDRESS.match(text):
        address = text.lower()
        known = [row for row in load_tokens() if row["address"] == address]
        return address, (known[0]["symbol"] if known else "not a factory token")
    matches = [row for row in load_tokens() if row["symbol"].upper() == text.upper()]
    if not matches:
        sys.exit("%s is not in tokens.csv. Pass the contract address instead." % text)
    return matches[0]["address"], matches[0]["symbol"]


def short(address):
    return address[:8] + ".." + address[-4:] if address else "-"


def transfers(token, count=10):
    address, label = resolve(token)
    data, seconds = call(TRANSFERS, {"token": address, "count": count})
    rows = data["EVM"]["Transfers"]
    print("1. transfers of %s (%s): %d rows in %.2f s" % (label, address, len(rows), seconds))
    for row in rows:
        t = row["Transfer"]
        print("  %s  %14.6f  $%-10.2f %s -> %s" % (row["Block"]["Time"], float(t["Amount"]),
              float(t["AmountInUSD"] or 0), short(t["Sender"]), short(t["Receiver"])))
    return seconds


def holders(token, count=10):
    address, label = resolve(token)
    data, seconds = call(HOLDERS, {"token": address, "count": count})
    evm = data["EVM"]
    now, ever = evm["now"][0], evm["ever"][0]
    supply = float(now["supply"] or 0)
    print("2. holders of %s (%s) in %.2f s" % (label, address, seconds))
    print("  hold it now: %s   ever held it: %s   tokens held: %s" % (
        format(int(now["holders"]), ","), format(int(ever["holders"]), ","), format(supply, ",.2f")))
    names = {value: name for name, value in CONTRACTS.items()}
    for row in evm["top"]:
        amount = float(row["Balance"]["Amount"])
        share = 100 * amount / supply if supply else 0
        print("  %s  %14.2f  %5.1f%%  %s" % (row["Holder"]["Address"], amount, share,
              names.get(row["Holder"]["Address"], "")))
    return seconds


def trades(token, count=10):
    address, label = resolve(token)
    data, seconds = call(TRADES, {"token": address, "count": count})
    rows = data["Trading"]["Trades"]
    print("3. DEX trades of %s (%s): %d rows in %.2f s" % (label, address, len(rows), seconds))
    for row in rows:
        print("  %s  %-4s %12.6f at $%-10.4f = $%-10.2f vs %-5s %-22s %s" % (
            row["Block"]["Time"], row["Side"], row["Amounts"]["Base"], row["PriceInUsd"] or 0,
            row["AmountsInUsd"]["Base"] or 0, row["Pair"]["QuoteToken"]["Symbol"],
            row["Pair"]["Market"]["Protocol"], short(row["Trader"]["Address"])))
    return seconds


def balance(wallet):
    if not ADDRESS.match(wallet):
        sys.exit("Pass a wallet address: 0x followed by 40 hex characters")
    data, seconds = call(BALANCE, {"wallet": wallet.lower()})
    held = [row for row in data["EVM"]["Balances"] if row["Balance"]["Amount"]]
    stock = {row["address"] for row in load_tokens()}
    print("4. balances of %s: %d tokens in %.2f s" % (wallet, len(held), seconds))
    for row in held:
        currency = row["Currency"]
        mark = "stock token" if currency["SmartContract"] in stock else ("gas token" if currency["Native"] else "")
        print("  %18.6f  %-10s %-42s %s" % (float(row["Balance"]["Amount"]), currency["Symbol"][:10],
              currency["SmartContract"] or "native", mark))
    return seconds


async def follow(address, seconds, on_trade):
    """One WebSocket, one subscription. Stops after `seconds`."""
    import websockets
    until = time.time() + seconds
    async with websockets.connect(STREAM + access_token(), subprotocols=["graphql-ws"], max_size=None) as socket:
        await socket.send(json.dumps({"type": "connection_init"}))
        await socket.send(json.dumps({"id": "trades", "type": "start",
                                      "payload": {"query": LIVE_TRADES, "variables": {"token": address}}}))
        while time.time() < until:
            try:
                message = json.loads(await asyncio.wait_for(socket.recv(), timeout=max(0.1, until - time.time())))
            except asyncio.TimeoutError:
                break
            if message.get("type") in ("error", "connection_error"):
                raise RuntimeError("stream error: " + json.dumps(message)[:300])
            if message.get("type") != "data":
                continue
            for row in ((message["payload"].get("data") or {}).get("Trading") or {}).get("Trades") or []:
                on_trade(row)


def stream(token, seconds=60):
    address, label = resolve(token)
    delays = []

    def show(row):
        block = datetime.strptime(row["Block"]["Time"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        delays.append(time.time() - block.timestamp())
        print("  %s  %-4s %12.6f at $%-10.4f = $%-10.2f vs %-5s %s" % (
            row["Block"]["Time"], row["Side"], row["Amounts"]["Base"], row["PriceInUsd"] or 0,
            row["AmountsInUsd"]["Base"] or 0, row["Pair"]["QuoteToken"]["Symbol"],
            row["Pair"]["Market"]["Protocol"]), flush=True)

    print("5. live trades of %s (%s) for %d seconds" % (label, address, seconds))
    asyncio.run(follow(address, seconds, show))
    if delays:
        delays.sort()
        print("  %d trades. Seconds from block time to arrival: median %.1f, slowest %.1f" % (
            len(delays), delays[len(delays) // 2], delays[-1]))
    else:
        print("  no trades in the window")


def window(days):
    """The last `days` full UTC days: (first date, last date, start time, end time)."""
    today = datetime.now(timezone.utc).date()
    first, last = today - timedelta(days=days), today - timedelta(days=1)
    return first.isoformat(), last.isoformat(), first.isoformat() + "T00:00:00Z", today.isoformat() + "T00:00:00Z"


def stats(days=30):
    since, till, start, end = window(days)
    daily, _ = call(DAILY_TRANSACTIONS, {"since": since, "till": till}, timeout=120)
    total, _ = call(WINDOW_TRANSACTIONS, {"since": since, "till": till}, timeout=120)
    addresses = [row["address"] for row in load_tokens()]
    traded, _ = call(STOCK_TRADES, {"tokens": addresses, "since": start, "before": end}, timeout=120)
    rows = daily["EVM"]["Transactions"]
    counts = [int(row["transactions"]) for row in rows]
    wallets = [int(row["wallets"]) for row in rows]
    whole = total["EVM"]["Transactions"][0]
    tokens = {}
    for row in traded["Trading"]["Trades"]:
        entry = tokens.setdefault(row["Pair"]["Token"]["Address"], [0, 0.0])
        entry[0] += int(row["trades"])
        entry[1] += float(row["usd"] or 0)
    print("Robinhood Chain, %s to %s (%d full UTC days)" % (since, till, len(rows)))
    for row in rows:
        print("  %s  %12s transactions  %9s wallets" % (row["Block"]["Date"],
              format(int(row["transactions"]), ","), format(int(row["wallets"]), ",")))
    print("  transactions: %s in total, median day %s" % (
        format(int(whole["transactions"]), ","), format(round(statistics.median(counts)), ",")))
    print("  wallets that sent a transaction: %s in the window, median day %s" % (
        format(int(whole["wallets"]), ","), format(round(statistics.median(wallets)), ",")))
    print("  stock tokens: %d in tokens.csv, %d traded on a DEX, %s trades, $%s" % (
        len(addresses), len(tokens), format(sum(v[0] for v in tokens.values()), ","),
        format(sum(v[1] for v in tokens.values()), ",.0f")))


def tokens():
    """Rebuild tokens.csv: every contract the factory created, with its ticker and name."""
    created, _ = call(FACTORY_TOKENS, {"factory": FACTORY})
    born = {row["Call"]["To"]: row["Block"]["Time"] for row in created["EVM"]["Calls"]}
    since, till, _, _ = window(30)
    named, _ = call(TOKEN_NAMES, {"tokens": sorted(born), "since": since, "till": till}, timeout=120)
    names = {}
    for row in named["EVM"]["Transfers"]:
        currency = row["Transfer"]["Currency"]
        names.setdefault(currency["SmartContract"], (currency["Symbol"], currency["Name"], row["transfers"]))
    with open(TOKENS_FILE, "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["address", "symbol", "name", "created_utc", "transfers_30d"])
        for address in sorted(born, key=lambda a: -int(names.get(a, ("", "", 0))[2])):
            symbol, name, count = names.get(address, ("", "", 0))
            writer.writerow([address, symbol, name, born[address], count])
    print("tokens.csv: %d contracts from the factory, %d with a transfer in the last 30 days" % (
        len(born), len(names)))


def everything(token, wallet):
    """The four queries in a row, with the time each one took."""
    times = [transfers(token, 5), holders(token, 5), trades(token, 5), balance(wallet)]
    print("four queries: %.2f s in total, %d API calls" % (sum(times), len(times)))


def main(args):
    command = args[0] if args else "help"
    rest = args[1:]
    if command == "transfers":
        transfers(rest[0] if rest else "NVDA")
    elif command == "holders":
        holders(rest[0] if rest else "NVDA")
    elif command == "trades":
        trades(rest[0] if rest else "NVDA")
    elif command == "balance" and rest:
        balance(rest[0])
    elif command == "stream":
        stream(rest[0] if rest else "NVDA", int(rest[1]) if len(rest) > 1 else 60)
    elif command == "stats":
        stats(int(rest[0]) if rest else 30)
    elif command == "tokens":
        tokens()
    elif command == "all" and len(rest) == 2:
        everything(rest[0], rest[1])
    else:
        print(__doc__.strip())


if __name__ == "__main__":
    main(sys.argv[1:])
