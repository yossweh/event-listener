#!/usr/bin/env python3
"""
📡 Event Listener — Real-Time Blockchain Event Monitor
Listen for on-chain events and send alerts via webhooks, Discord, Telegram, or console.
"""

import json
import sys
import os
import time
import signal
import hashlib
from pathlib import Path
from datetime import datetime, timezone

try:
    from web3 import Web3
    from web3.middleware import geth_poa_middleware
except ImportError:
    print("❌ Missing dependencies. Run: pip install web3")
    sys.exit(1)


# ──────────────────────────────────────────────
# Chain Configurations
# ──────────────────────────────────────────────

CHAINS = {
    "ethereum": {"name": "Ethereum", "symbol": "ETH", "chain_id": 1, "rpc": "https://ethereum.publicnode.com", "explorer": "https://etherscan.io"},
    "base": {"name": "Base", "symbol": "ETH", "chain_id": 8453, "rpc": "https://base.publicnode.com", "explorer": "https://basescan.org"},
    "arbitrum": {"name": "Arbitrum", "symbol": "ETH", "chain_id": 42161, "rpc": "https://arbitrum-one.publicnode.com", "explorer": "https://arbiscan.io"},
    "optimism": {"name": "Optimism", "symbol": "ETH", "chain_id": 10, "rpc": "https://optimism.publicnode.com", "explorer": "https://optimistic.etherscan.io"},
    "polygon": {"name": "Polygon", "symbol": "POL", "chain_id": 137, "rpc": "https://polygon-bor.publicnode.com", "explorer": "https://polygonscan.com"},
    "bsc": {"name": "BSC", "symbol": "BNB", "chain_id": 56, "rpc": "https://bsc.publicnode.com", "explorer": "https://bscscan.com"},
    "avalanche": {"name": "Avalanche", "symbol": "AVAX", "chain_id": 43114, "rpc": "https://avalanche-c-chain.publicnode.com", "explorer": "https://snowtrace.io"},
    "linea": {"name": "Linea", "symbol": "ETH", "chain_id": 59144, "rpc": "https://linea.drpc.org", "explorer": "https://lineascan.build"},
    "scroll": {"name": "Scroll", "symbol": "ETH", "chain_id": 534352, "rpc": "https://scroll.drpc.org", "explorer": "https://scrollscan.com"},
    "zksync": {"name": "zkSync", "symbol": "ETH", "chain_id": 324, "rpc": "https://zksync-era.drpc.org", "explorer": "https://explorer.zksync.io"},
    "blast": {"name": "Blast", "symbol": "ETH", "chain_id": 81457, "rpc": "https://blast.drpc.org", "explorer": "https://blastscan.io"},
    "sepolia": {"name": "Sepolia", "symbol": "ETH", "chain_id": 11155111, "rpc": "https://ethereum-sepolia.publicnode.com", "explorer": "https://sepolia.etherscan.io", "testnet": True},
}

# ──────────────────────────────────────────────
# Common Event Signatures
# ──────────────────────────────────────────────

COMMON_EVENTS = {
    "Transfer": "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",
    "Approval": "0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925",
    "ApprovalForAll": "0x17307eab39ab6107e8899845ad3d59bd9653f200f220920489ca2b5937696c31",
    "OwnershipTransferred": "0x8be0079c531659141344cd1fd0a4f28419497f9722a3daafe3b4186f6b6457e0",
    "Swap": "0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822",
    "Sync": "0x1c411e9a96e071241c2f21f7726b17ae89e3cab4c78be50e062b03a9fffbbad1",
    "Mint": "0x4c209b5fc8ad50758f13e2e1088ba56a560dff690a1c6fef26394f4c03821c4f",
    "TransferSingle": "0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62",
    "TransferBatch": "0x4a39dc06d4c0dbc64b70af90fd698a233a518aa5d07e595d983b8c0526c8f7fb",
}

EVENT_ABI = {
    "Transfer": {"inputs": [
        {"name": "from", "type": "address", "indexed": True},
        {"name": "to", "type": "address", "indexed": True},
        {"name": "value", "type": "uint256", "indexed": False},
    ]},
    "Approval": {"inputs": [
        {"name": "owner", "type": "address", "indexed": True},
        {"name": "spender", "type": "address", "indexed": True},
        {"name": "value", "type": "uint256", "indexed": False},
    ]},
    "OwnershipTransferred": {"inputs": [
        {"name": "previousOwner", "type": "address", "indexed": True},
        {"name": "newOwner", "type": "address", "indexed": True},
    ]},
    "Swap": {"inputs": [
        {"name": "sender", "type": "address", "indexed": True},
        {"name": "amount0In", "type": "uint256", "indexed": False},
        {"name": "amount1In", "type": "uint256", "indexed": False},
        {"name": "amount0Out", "type": "uint256", "indexed": False},
        {"name": "amount1Out", "type": "uint256", "indexed": False},
        {"name": "to", "type": "address", "indexed": True},
    ]},
}


# ──────────────────────────────────────────────
# Core Functions
# ──────────────────────────────────────────────


def connect(chain_id: str):
    """Connect to a chain via RPC."""
    config = CHAINS[chain_id]
    w3 = Web3(Web3.HTTPProvider(config["rpc"], request_kwargs={"timeout": 30}))
    if chain_id in ["bsc", "polygon"]:
        try:
            from web3.middleware import geth_poa_middleware
            w3.middleware_onion.inject(geth_poa_middleware, layer=0)
        except Exception:
            pass
    if not w3.is_connected():
        raise ConnectionError(f"Failed to connect to {config['name']}")
    return w3


def compute_topic0(event_sig: str) -> str:
    """Compute topic0 from event signature string."""
    return "0x" + Web3.keccak(text=event_sig).hex()


def decode_log(log: dict, event_name: str = None) -> dict:
    """Decode a raw log into structured data."""
    topics = log.get("topics", [])
    data = log.get("data", "0x")

    result = {
        "address": log.get("address", ""),
        "block": log.get("blockNumber", 0),
        "tx_hash": log.get("transactionHash", ""),
        "log_index": log.get("logIndex", 0),
    }

    if not topics:
        return result

    topic0 = topics[0].hex() if isinstance(topics[0], bytes) else topics[0]

    # Match known event
    matched_event = event_name
    if not matched_event:
        for name, sig in COMMON_EVENTS.items():
            if sig == topic0:
                matched_event = name
                break

    result["event"] = matched_event or "unknown"
    result["topic0"] = topic0

    # Decode indexed params from topics
    if matched_event and matched_event in EVENT_ABI:
        inputs = EVENT_ABI[matched_event]["inputs"]
        params = {}
        topic_idx = 1
        data_idx = 0

        data_bytes = bytes.fromhex(data[2:]) if data.startswith("0x") else bytes.fromhex(data)

        for inp in inputs:
            name = inp["name"]
            ptype = inp["type"]
            indexed = inp.get("indexed", False)

            if indexed and topic_idx < len(topics):
                t = topics[topic_idx]
                t_bytes = t if isinstance(t, bytes) else bytes.fromhex(t[2:] if t.startswith("0x") else t)
                if ptype == "address":
                    params[name] = "0x" + t_bytes[-20:].hex()
                else:
                    params[name] = int.from_bytes(t_bytes, "big")
                topic_idx += 1
            elif not indexed:
                if data_idx * 32 + 32 <= len(data_bytes):
                    chunk = data_bytes[data_idx*32:(data_idx+1)*32]
                    if ptype == "address":
                        params[name] = "0x" + chunk[-20:].hex()
                    else:
                        params[name] = int.from_bytes(chunk, "big")
                    data_idx += 1

        result["params"] = params
    else:
        # Raw decode
        result["topics"] = [t.hex() if isinstance(t, bytes) else t for t in topics]
        result["data"] = data

    return result


def format_event(decoded: dict, config: dict) -> str:
    """Format decoded event as human-readable string."""
    event = decoded.get("event", "unknown")
    addr = decoded.get("address", "")
    block = decoded.get("block", 0)
    tx = decoded.get("tx_hash", "")
    params = decoded.get("params", {})

    short_tx = tx[:16] + "..." if isinstance(tx, str) and len(tx) > 16 else tx

    lines = [f"📣 {event} | Block {block}"]
    lines.append(f"   Contract: {addr}")
    lines.append(f"   TX: {short_tx}")

    if params:
        for k, v in params.items():
            if isinstance(v, int) and v > 10**18:
                lines.append(f"   {k}: {v / 10**18:,.4f} ({v:,})")
            elif isinstance(v, str) and len(v) == 42:
                lines.append(f"   {k}: {v}")
            else:
                lines.append(f"   {k}: {v}")

    lines.append(f"   🔗 {config['explorer']}/tx/{tx}")
    return "\n".join(lines)


# ──────────────────────────────────────────────
# Alert Channels
# ──────────────────────────────────────────────


def send_webhook(url: str, message: str, data: dict = None):
    """Send alert via webhook (generic POST)."""
    try:
        import requests
        payload = {"text": message, "data": data}
        resp = requests.post(url, json=payload, timeout=10)
        return resp.status_code == 200
    except Exception as e:
        print(f"  ⚠️ Webhook error: {e}")
        return False


def send_discord(webhook_url: str, message: str, data: dict = None):
    """Send alert via Discord webhook."""
    try:
        import requests
        embed = {
            "title": "📡 Blockchain Event",
            "description": message,
            "color": 0x00ff00,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        if data:
            embed["fields"] = []
            for k, v in list(data.items())[:10]:
                embed["fields"].append({"name": k, "value": str(v)[:100], "inline": True})

        payload = {"embeds": [embed]}
        resp = requests.post(webhook_url, json=payload, timeout=10)
        return resp.status_code in [200, 204]
    except Exception as e:
        print(f"  ⚠️ Discord error: {e}")
        return False


def send_telegram(bot_token: str, chat_id: str, message: str):
    """Send alert via Telegram bot."""
    try:
        import requests
        url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
        payload = {"chat_id": chat_id, "text": message, "parse_mode": "HTML"}
        resp = requests.post(url, json=payload, timeout=10)
        return resp.status_code == 200
    except Exception as e:
        print(f"  ⚠️ Telegram error: {e}")
        return False


def send_alert(alert_config: dict, message: str, data: dict = None):
    """Send alert through configured channel."""
    channel = alert_config.get("channel", "console")

    if channel == "console":
        print(message)
    elif channel == "webhook":
        send_webhook(alert_config["url"], message, data)
    elif channel == "discord":
        send_discord(alert_config["webhook_url"], message, data)
    elif channel == "telegram":
        send_telegram(alert_config["bot_token"], alert_config["chat_id"], message)


# ──────────────────────────────────────────────
# Filter Engine
# ──────────────────────────────────────────────


class EventFilter:
    """Configurable event filter with matching rules."""

    def __init__(self, config: dict):
        self.addresses = [a.lower() for a in config.get("addresses", [])]
        self.events = config.get("events", [])
        self.event_topics = [COMMON_EVENTS.get(e, compute_topic0(e)) for e in self.events if e in COMMON_EVENTS or "(" in e]
        self.min_value = config.get("min_value", 0)
        self.from_addresses = [a.lower() for a in config.get("from_addresses", [])]
        self.to_addresses = [a.lower() for a in config.get("to_addresses", [])]
        self.custom_topics = config.get("topics", [])

    def get_filter_params(self) -> dict:
        """Build eth_getLogs filter params."""
        params = {}

        if self.addresses:
            params["address"] = [Web3.to_checksum_address(a) for a in self.addresses]

        if self.event_topics:
            params["topics"] = [self.event_topics]

        return params

    def matches(self, decoded: dict) -> bool:
        """Check if a decoded event matches filter rules."""
        # Address filter
        if self.addresses and decoded.get("address", "").lower() not in self.addresses:
            return False

        # Event type filter
        if self.events and decoded.get("event", "") not in self.events:
            return False

        # Value filter
        params = decoded.get("params", {})
        value = params.get("value", params.get("amount", 0))
        if isinstance(value, int) and self.min_value > 0 and value < self.min_value:
            return False

        # From filter
        if self.from_addresses:
            from_addr = params.get("from", "").lower()
            if from_addr not in self.from_addresses:
                return False

        # To filter
        if self.to_addresses:
            to_addr = params.get("to", "").lower()
            if to_addr not in self.to_addresses:
                return False

        return True


# ──────────────────────────────────────────────
# Listener Engine
# ──────────────────────────────────────────────


class EventListener:
    """Real-time blockchain event listener."""

    def __init__(self, chain_id: str, event_filter: EventFilter, alert_config: dict, poll_interval: int = 12):
        self.chain_id = chain_id
        self.config = CHAINS[chain_id]
        self.w3 = connect(chain_id)
        self.filter = event_filter
        self.alert_config = alert_config
        self.poll_interval = poll_interval
        self.running = False
        self.events_count = 0
        self.state_file = Path.home() / f".event_listener_{chain_id}.json"
        self.last_block = self._load_state()

    def _load_state(self) -> int:
        """Load last processed block from state file."""
        if self.state_file.exists():
            try:
                data = json.loads(self.state_file.read_text())
                return data.get("last_block", 0)
            except Exception:
                pass
        return 0

    def _save_state(self, block: int):
        """Save last processed block to state file."""
        self.state_file.write_text(json.dumps({"last_block": block, "updated": datetime.now(timezone.utc).isoformat()}))

    def start(self, from_block: int = None):
        """Start listening for events."""
        self.running = True

        if from_block:
            self.last_block = from_block
        elif self.last_block == 0:
            self.last_block = self.w3.eth.block_number - 10  # Start from 10 blocks ago

        # Setup signal handler
        signal.signal(signal.SIGINT, lambda s, f: self.stop())
        signal.signal(signal.SIGTERM, lambda s, f: self.stop())

        print(f"\n{'='*65}")
        print(f"  📡 Event Listener — {self.config['name']}")
        print(f"{'='*65}")
        print(f"  Chain:     {self.config['name']} (ID: {self.config['chain_id']})")
        print(f"  RPC:       {self.config['rpc']}")
        print(f"  From block: {self.last_block}")
        print(f"  Poll interval: {self.poll_interval}s")

        if self.filter.addresses:
            print(f"  Addresses: {len(self.filter.addresses)} contract(s)")
        if self.filter.events:
            print(f"  Events:    {', '.join(self.filter.events)}")
        if self.filter.from_addresses:
            print(f"  From:      {len(self.filter.from_addresses)} address(es)")
        if self.filter.to_addresses:
            print(f"  To:        {len(self.filter.to_addresses)} address(es)")

        alert_ch = self.alert_config.get("channel", "console")
        print(f"  Alerts:    {alert_ch}")
        print(f"\n  👁️ Listening... (Ctrl+C to stop)\n")

        try:
            while self.running:
                self._poll()
                time.sleep(self.poll_interval)
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()

    def stop(self):
        """Stop listening."""
        self.running = False
        self._save_state(self.last_block)
        print(f"\n  ⏹️ Stopped. Processed {self.events_count} events. Last block: {self.last_block}\n")

    def _poll(self):
        """Poll for new events."""
        try:
            current_block = self.w3.eth.block_number
        except Exception as e:
            print(f"  ⚠️ RPC error: {str(e)[:60]}")
            return

        if current_block <= self.last_block:
            return

        # Process in chunks to avoid RPC limits
        from_block = self.last_block + 1
        to_block = min(current_block, from_block + 1000)

        filter_params = self.filter.get_filter_params()
        filter_params["fromBlock"] = from_block
        filter_params["toBlock"] = to_block

        try:
            logs = self.w3.eth.get_logs(filter_params)
        except Exception as e:
            error_str = str(e)
            if "too many results" in error_str.lower() or "limit" in error_str.lower():
                # Reduce range
                to_block = from_block + 100
                filter_params["toBlock"] = to_block
                try:
                    logs = self.w3.eth.get_logs(filter_params)
                except Exception:
                    self.last_block = to_block
                    return
            else:
                print(f"  ⚠️ get_logs error: {str(e)[:80]}")
                self.last_block = to_block
                return

        for log in logs:
            decoded = decode_log(log)

            if self.filter.matches(decoded):
                self.events_count += 1
                message = format_event(decoded, self.config)
                send_alert(self.alert_config, f"```\n{message}\n```", decoded)

        self.last_block = to_block
        self._save_state(to_block)

        if current_block > to_block:
            # Still catching up
            blocks_behind = current_block - to_block
            if blocks_behind > 100:
                print(f"  ⏳ Catching up... {blocks_behind} blocks behind (block {to_block})")


# ──────────────────────────────────────────────
# Preset Monitors
# ──────────────────────────────────────────────


def monitor_large_transfers(chain_id: str, min_eth: float = 10.0, alert_config: dict = None):
    """Monitor for large ETH/token transfers."""
    config = CHAINS[chain_id]
    min_wei = int(min_eth * 10**18)

    print(f"\n  🐋 Monitoring large transfers on {config['name']}")
    print(f"  Min value: {min_eth} ETH/tokens\n")

    event_filter = EventFilter({
        "events": ["Transfer"],
        "min_value": min_wei,
    })

    if not alert_config:
        alert_config = {"channel": "console"}

    listener = EventListener(chain_id, event_filter, alert_config)
    listener.start()


def monitor_contract_events(chain_id: str, contract_address: str, events: list[str] = None, alert_config: dict = None):
    """Monitor events from a specific contract."""
    config = CHAINS[chain_id]

    print(f"\n  📋 Monitoring contract on {config['name']}")
    print(f"  Contract: {contract_address}")
    if events:
        print(f"  Events: {', '.join(events)}")
    print()

    event_filter = EventFilter({
        "addresses": [contract_address],
        "events": events or [],
    })

    if not alert_config:
        alert_config = {"channel": "console"}

    listener = EventListener(chain_id, event_filter, alert_config)
    listener.start()


def monitor_new_contracts(chain_id: str, alert_config: dict = None):
    """Monitor for new contract deployments (empty to address in tx)."""
    config = CHAINS[chain_id]

    print(f"\n  🏗️ Monitoring new contract deployments on {config['name']}\n")

    # We poll blocks and check for contract creations
    w3 = connect(chain_id)
    if not alert_config:
        alert_config = {"channel": "console"}

    last_block_file = Path.home() / f".new_contracts_{chain_id}.json"
    last_block = 0
    if last_block_file.exists():
        try:
            last_block = json.loads(last_block_file.read_text()).get("last_block", 0)
        except Exception:
            pass

    if last_block == 0:
        last_block = w3.eth.block_number - 10

    print(f"  From block: {last_block}")
    print(f"  👁️ Listening... (Ctrl+C to stop)\n")

    running = True
    def stop(s, f):
        nonlocal running
        running = False
    signal.signal(signal.SIGINT, stop)

    count = 0
    while running:
        try:
            current = w3.eth.block_number
        except Exception:
            time.sleep(12)
            continue

        if current <= last_block:
            time.sleep(12)
            continue

        for block_num in range(last_block + 1, min(current + 1, last_block + 101)):
            try:
                block = w3.eth.get_block(block_num, full_transactions=True)
                for tx in block.transactions:
                    if tx.get("to") is None:
                        # Contract creation
                        receipt = w3.eth.get_transaction_receipt(tx["hash"])
                        contract_addr = receipt.get("contractAddress", "")
                        if contract_addr:
                            count += 1
                            msg = (
                                f"🏗️ New Contract Deployed\n"
                                f"   Creator: {tx['from']}\n"
                                f"   Contract: {contract_addr}\n"
                                f"   Block: {block_num}\n"
                                f"   TX: {tx['hash'].hex() if isinstance(tx['hash'], bytes) else tx['hash']}\n"
                                f"   🔗 {config['explorer']}/address/{contract_addr}"
                            )
                            send_alert(alert_config, f"```\n{msg}\n```")
            except Exception:
                pass

        last_block = min(current, last_block + 100)
        last_block_file.write_text(json.dumps({"last_block": last_block}))
        time.sleep(12)

    print(f"\n  ⏹️ Stopped. Found {count} new contracts.\n")


def monitor_whitelist(chain_id: str, addresses: list[str], alert_config: dict = None):
    """Monitor all activity for specific addresses."""
    config = CHAINS[chain_id]

    print(f"\n  👁️ Monitoring {len(addresses)} address(es) on {config['name']}\n")

    event_filter = EventFilter({
        "events": ["Transfer", "Approval"],
        "from_addresses": addresses,
        "to_addresses": addresses,
    })

    if not alert_config:
        alert_config = {"channel": "console"}

    listener = EventListener(chain_id, event_filter, alert_config)
    listener.start()


# ──────────────────────────────────────────────
# Config File Support
# ──────────────────────────────────────────────


def load_config(filepath: str) -> dict:
    """Load listener config from JSON/YAML file."""
    path = Path(filepath)
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {filepath}")

    content = path.read_text()

    if filepath.endswith(".json"):
        return json.loads(content)
    elif filepath.endswith((".yaml", ".yml")):
        try:
            import yaml
            return yaml.safe_load(content)
        except ImportError:
            print("  ❌ PyYAML not installed. Use JSON or: pip install pyyaml")
            sys.exit(1)
    else:
        return json.loads(content)


def generate_config(filepath: str = "listener_config.json"):
    """Generate a sample config file."""
    sample = {
        "chain": "ethereum",
        "poll_interval": 12,
        "filter": {
            "addresses": ["0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2"],
            "events": ["Transfer", "Approval"],
            "min_value": 0,
            "from_addresses": [],
            "to_addresses": [],
        },
        "alert": {
            "channel": "console",
            "webhook_url": "",
            "bot_token": "",
            "chat_id": "",
        },
    }

    Path(filepath).write_text(json.dumps(sample, indent=2))
    print(f"\n  📝 Config saved: {filepath}")
    print(f"     Edit and run: python event_listener.py run --config {filepath}\n")


# ──────────────────────────────────────────────
# CLI
# ──────────────────────────────────────────────


def print_help():
    print("""
📡 Event Listener v1.0 — Real-Time Blockchain Event Monitor

USAGE:
  python event_listener.py <command> [options]

COMMANDS:
  listen      Start listening for events (config file)
  transfers   Monitor large transfers
  contract    Monitor a specific contract
  contracts   Monitor new contract deployments
  watch       Monitor specific wallet addresses
  scan        Scan recent blocks for events (one-shot)
  config      Generate sample config file
  chains      List supported chains
  help        Show this help

LISTEN (config file):
  python event_listener.py listen --config config.json
  python event_listener.py listen --config config.yaml

TRANSFERS:
  python event_listener.py transfers --chain ethereum --min 10
  python event_listener.py transfers --chain base --min 1 --discord https://discord.com/api/webhooks/...

CONTRACT:
  python event_listener.py contract --chain ethereum --address 0x... --events Transfer,Swap
  python event_listener.py contract --chain base --address 0x... --telegram BOT_TOKEN:CHAT_ID

CONTRACTS (new deployments):
  python event_listener.py contracts --chain ethereum
  python event_listener.py contracts --chain base --discord WEBHOOK_URL

WATCH (wallet monitoring):
  python event_listener.py watch --chain ethereum --addresses wallets.txt
  python event_listener.py watch --chain bsc --address 0x... --address 0x...

SCAN (one-shot):
  python event_listener.py scan --chain ethereum --from-block 18000000 --to-block 18000100
  python event_listener.py scan --chain base --blocks 100 --events Transfer --address 0x...

CONFIG:
  python event_listener.py config listener_config.json

ALERT CHANNELS:
  --console           Print to console (default)
  --webhook URL       Generic webhook POST
  --discord URL       Discord webhook
  --telegram TOKEN:ID Telegram bot

SUPPORTED CHAINS:
  ethereum, base, arbitrum, optimism, polygon, bsc,
  avalanche, linea, scroll, zksync, blast, sepolia
""")


def main():
    args = sys.argv[1:]

    if not args or args[0] == "help":
        print_help()
        return

    command = args[0]

    # Parse flags
    flags = {}
    i = 1
    while i < len(args):
        if args[i].startswith("--"):
            key = args[i][2:].replace("-", "_")
            if i + 1 < len(args) and not args[i + 1].startswith("--"):
                val = args[i + 1]
                # Handle multiple values for same key
                if key in flags:
                    if isinstance(flags[key], list):
                        flags[key].append(val)
                    else:
                        flags[key] = [flags[key], val]
                else:
                    flags[key] = val
                i += 2
            else:
                flags[key] = True
                i += 1
        else:
            i += 1

    if command == "chains":
        print(f"\n  🌐 Supported Chains ({len(CHAINS)}):\n")
        for cid, config in CHAINS.items():
            testnet = " (testnet)" if config.get("testnet") else ""
            print(f"  {config['name']:<15} {cid:<15} Chain ID: {config['chain_id']}{testnet}")
        print()
        return

    if command == "config":
        filepath = args[1] if len(args) > 1 else "listener_config.json"
        generate_config(filepath)
        return

    # Build alert config
    def build_alert():
        if flags.get("console"):
            return {"channel": "console"}
        if flags.get("webhook"):
            return {"channel": "webhook", "url": flags["webhook"]}
        if flags.get("discord"):
            return {"channel": "discord", "webhook_url": flags["discord"]}
        if flags.get("telegram"):
            parts = flags["telegram"].split(":")
            if len(parts) == 2:
                return {"channel": "telegram", "bot_token": parts[0], "chat_id": parts[1]}
        return {"channel": "console"}

    if command == "listen":
        config_file = flags.get("config")
        if not config_file:
            print("  ❌ --config required")
            return
        cfg = load_config(config_file)
        chain = cfg.get("chain", "ethereum")
        filter_cfg = cfg.get("filter", {})
        alert_cfg = cfg.get("alert", {"channel": "console"})
        interval = cfg.get("poll_interval", 12)

        event_filter = EventFilter(filter_cfg)
        listener = EventListener(chain, event_filter, alert_cfg, interval)
        listener.start()
        return

    if command == "transfers":
        chain = flags.get("chain", "ethereum")
        min_eth = float(flags.get("min", 10))
        monitor_large_transfers(chain, min_eth, build_alert())
        return

    if command == "contract":
        chain = flags.get("chain", "ethereum")
        address = flags.get("address")
        if not address:
            print("  ❌ --address required")
            return
        events = None
        if flags.get("events"):
            events = [e.strip() for e in flags["events"].split(",")]
        monitor_contract_events(chain, address, events, build_alert())
        return

    if command == "contracts":
        chain = flags.get("chain", "ethereum")
        monitor_new_contracts(chain, build_alert())
        return

    if command == "watch":
        chain = flags.get("chain", "ethereum")
        addresses = []
        if isinstance(flags.get("address"), list):
            addresses = flags["address"]
        elif flags.get("address"):
            addresses = [flags["address"]]
        if flags.get("addresses"):
            for line in Path(flags["addresses"]).read_text().strip().split("\n"):
                line = line.strip()
                if line and line.startswith("0x"):
                    addresses.append(line)
        if not addresses:
            print("  ❌ --address or --addresses required")
            return
        monitor_whitelist(chain, addresses, build_alert())
        return

    if command == "scan":
        chain = flags.get("chain", "ethereum")
        from_block = int(flags.get("from_block", 0))
        to_block = flags.get("to_block")
        blocks = int(flags.get("blocks", 100))
        address = flags.get("address")
        events = None
        if flags.get("events"):
            events = [e.strip() for e in flags["events"].split(",")]

        config = CHAINS[chain]
        w3 = connect(chain)

        if from_block == 0:
            from_block = w3.eth.block_number - blocks
        if not to_block:
            to_block = from_block + blocks
        else:
            to_block = int(to_block)

        print(f"\n  🔍 Scanning {config['name']} blocks {from_block}-{to_block}")

        filter_params = {}
        if address:
            addrs = address if isinstance(address, list) else [address]
            filter_params["address"] = [Web3.to_checksum_address(a) for a in addrs]
        if events:
            topics = [COMMON_EVENTS.get(e) for e in events if e in COMMON_EVENTS]
            if topics:
                filter_params["topics"] = [topics]

        filter_params["fromBlock"] = from_block
        filter_params["toBlock"] = to_block

        try:
            logs = w3.eth.get_logs(filter_params)
        except Exception as e:
            print(f"  ❌ Error: {e}")
            return

        print(f"  Found {len(logs)} event(s)\n")

        for log in logs:
            decoded = decode_log(log)
            message = format_event(decoded, config)
            print(message)
            print()

        return

    print(f"  ❌ Unknown command: {command}")
    print_help()


if __name__ == "__main__":
    main()
