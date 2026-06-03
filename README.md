# 📡 Event Listener

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Python 3.8+](https://img.shields.io/badge/Python-3.8+-blue.svg)](https://www.python.org/)

> Real-time blockchain event monitoring with alerts via console, webhooks, Discord, and Telegram.

## 🎯 What Is This?

Event Listener monitors blockchain events in real-time and sends alerts when something interesting happens:

- **Large Transfers** — Get notified when whales move tokens
- **Contract Events** — Monitor any contract for specific events (Swap, Mint, Transfer, etc.)
- **New Deployments** — Detect new contract deployments as they happen
- **Wallet Activity** — Track all activity for specific addresses
- **Custom Filters** — Combine event type, value threshold, from/to addresses

## 🤔 Who Needs This?

- **Traders** monitoring whale movements and large swaps
- **Developers** tracking contract events during testing
- **Security researchers** watching for suspicious contract deployments
- **DeFi users** monitoring their positions and approvals
- **MEV searchers** detecting new liquidity events
- **Project teams** monitoring their protocol activity

## ⚡ Features

- 📡 **Real-time polling** — continuous block scanning with configurable intervals
- 📣 **Multi-channel alerts** — Console, Webhook, Discord, Telegram
- 🐋 **Large transfer monitor** — filter by minimum value
- 🏗️ **New contract detector** — catch deployments as they happen
- 👁️ **Wallet tracker** — monitor specific addresses for all activity
- 🔍 **One-shot scan** — scan historical blocks for events
- 📚 **Built-in event decoding** — Transfer, Approval, Swap, Mint, and more
- 📂 **Config file support** — JSON/YAML configuration for complex setups
- 💾 **State persistence** — resumes from last processed block after restart
- 🌐 **12 chains**: Ethereum, Base, Arbitrum, Optimism, Polygon, BSC, Avalanche, Linea, Scroll, zkSync, Blast, Sepolia

## 📦 Installation

```bash
git clone https://github.com/yossweh/event-listener.git
cd event-listener
pip install -r requirements.txt
```

## 🚀 Quick Start

```bash
# Monitor large transfers on Ethereum (>10 ETH)
python event_listener.py transfers --chain ethereum --min 10

# Monitor a specific contract
python event_listener.py contract --chain base --address 0x... --events Transfer,Swap

# Monitor new contract deployments
python event_listener.py contracts --chain ethereum

# Monitor specific wallets
python event_listener.py watch --chain ethereum --address 0xYourAddress

# Scan historical blocks (one-shot)
python event_listener.py scan --chain base --blocks 1000 --events Transfer

# Generate config file
python event_listener.py config my_config.json
```

## 📣 Alert Channels

```bash
# Console (default)
python event_listener.py transfers --chain ethereum --min 10 --console

# Discord webhook
python event_listener.py transfers --chain ethereum --min 10 \
  --discord https://discord.com/api/webhooks/xxx/yyy

# Telegram bot
python event_listener.py transfers --chain ethereum --min 10 \
  --telegram BOT_TOKEN:CHAT_ID

# Generic webhook
python event_listener.py transfers --chain ethereum --min 10 \
  --discord https://your-server.com/webhook
```

## 📂 Config File

```json
{
  "chain": "ethereum",
  "poll_interval": 12,
  "filter": {
    "addresses": ["0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2"],
    "events": ["Transfer", "Approval"],
    "min_value": 1000000000000000000,
    "from_addresses": [],
    "to_addresses": []
  },
  "alert": {
    "channel": "discord",
    "webhook_url": "https://discord.com/api/webhooks/xxx/yyy"
  }
}
```

```bash
python event_listener.py listen --config my_config.json
```

## 📊 Sample Output

```
=================================================================
  📡 Event Listener — Ethereum
=================================================================
  Chain:     Ethereum (ID: 1)
  From block: 18500000
  Events:    Transfer
  Alerts:    console

  👁️ Listening... (Ctrl+C to stop)

📣 Transfer | Block 18500042
   Contract: 0xdAC17F958D2ee523a2206206994597C13D831ec7
   TX: 0xabcd12345678...
   from: 0x1234...5678
   to: 0x9876...5432
   value: 500,000.0000 (500,000,000,000)
   🔗 https://etherscan.io/tx/0xabcd1234...
```

## 📁 Project Structure

```
event-listener/
├── event_listener.py   # Main listener engine (800+ lines)
├── requirements.txt    # Python dependencies
├── .gitignore          # Git ignore rules
├── LICENSE             # MIT License
└── README.md           # This file
```

## 📜 License

MIT License — free to use, modify, and distribute.
