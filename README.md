# PyTradeLocker SDK: Python SDK for the MetaRPC TradeLocker API

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Read accounts, stream prices and trade on TradeLocker from Python. You talk to the MetaRPC cloud over gRPC, so you run no trading terminal.

> **Demo accounts only for now.** The production service currently accepts TradeLocker demo accounts, not live ones.

> **Money warning.** An open connection is billed until you disconnect it. The first hour is the minimum. Closing the program does not stop it.
> Always call `disconnect_all` in a `finally` block.

**Before you connect.** [Estimate the cost](https://mrpc.pro/tools/terminal-cost?lang=en&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_en). Select **cTrader / TradeLocker**, set the number of connected accounts and enter zero copiers for an API-only estimate. [Preview the Python REST request](https://livecodes.io/?mode=result&config=https://raw.githubusercontent.com/MetaRPC/MetaRPC/0243b5b48ba2d9336d17efe451fc492f5b6d1d2a/request-lab/livecodes.json&htmlAttrs=data-lab%3D%22tl--python%22) without credentials. [Check the public TradeLocker REST contract](https://mrpc.pro/openapi/tl.json) or [run the Postman and Bruno checks](https://github.com/MetaRPC/MetaRPC/tree/main/api-clients). The SDK below uses gRPC.

<details>
<summary>Cost calculator in 16 languages</summary>

[English](https://mrpc.pro/tools/terminal-cost?lang=en&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_en) · [Español](https://mrpc.pro/tools/terminal-cost?lang=es&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_es) · [Português](https://mrpc.pro/tools/terminal-cost?lang=pt&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_pt) · [Français](https://mrpc.pro/tools/terminal-cost?lang=fr&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_fr) · [Русский](https://mrpc.pro/tools/terminal-cost?lang=ru&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_ru) · [中文](https://mrpc.pro/tools/terminal-cost?lang=zh&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_zh) · [日本語](https://mrpc.pro/tools/terminal-cost?lang=ja&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_ja) · [한국어](https://mrpc.pro/tools/terminal-cost?lang=ko&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_ko) · [العربية](https://mrpc.pro/tools/terminal-cost?lang=ar&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_ar) · [हिन्दी](https://mrpc.pro/tools/terminal-cost?lang=hi&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_hi) · [Bahasa Indonesia](https://mrpc.pro/tools/terminal-cost?lang=id&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_id) · [Türkçe](https://mrpc.pro/tools/terminal-cost?lang=tr&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_tr) · [Tiếng Việt](https://mrpc.pro/tools/terminal-cost?lang=vi&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_vi) · [ไทย](https://mrpc.pro/tools/terminal-cost?lang=th&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_th) · [বাংলা](https://mrpc.pro/tools/terminal-cost?lang=bn&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_bn) · [اردو](https://mrpc.pro/tools/terminal-cost?lang=ur&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=pytradelocker_ur)

</details>

## Install

Python 3.11 or newer. Install from this repository, best in a virtual environment:

```bash
python -m venv .venv
.venv\Scripts\activate          # Linux and macOS: source .venv/bin/activate
pip install "git+https://github.com/MetaRPC/PyTradeLocker.git#subdirectory=package"
```

## Quick start

```python
import asyncio
import os
from MetaRpcTradeLocker import TradeLockerAccount, to_decimal

async def main():
    # Get your API key at https://mrpc.pro/my and put it in the environment variable MRPC_API_KEY.
    async with TradeLockerAccount() as account:
        env = os.environ
        await account.authenticate_with_password(env["TRADELOCKER_EMAIL"], env["TRADELOCKER_PASSWORD"], env["TRADELOCKER_SERVER"])

        # Show the accounts and let the user choose one
        for a in account.accounts:
            print(a.account_number, a.name, a.currency, "live" if a.live else "demo")
        number = input("Account number: ")
        chosen = next((a for a in account.accounts if a.account_number == number and not a.live), None)
        if chosen is None:
            print("Not one of your demo accounts.")
            return

        try:
            await account.connect(chosen.account_id)
            summary = await account.account_summary()
            print(to_decimal(summary.balance), summary.currency)
        finally:
            failed = await account.disconnect_all()  # stops the billing, also after an error or Ctrl+C
            if failed:
                print("WARNING: a connection may still be open and billed. Check https://mrpc.pro/my")

try:
    asyncio.run(main())
except KeyboardInterrupt:
    print("Stopped.")
```

Keep passwords and keys out of your source files.
Without a key the SDK uses `TRIAL`: about 15 minutes, 3 connections per sign-in. Never trade with a trial unattended.

## Examples

```bash
git clone https://github.com/MetaRPC/PyTradeLocker.git
cd PyTradeLocker
pip install ./package
python examples/quickstart.py
```

| File | What it does |
| :-- | :-- |
| [quickstart.py](examples/quickstart.py) | reads the account and one price |
| [streaming.py](examples/streaming.py) | prints live prices for 30 seconds |
| [low_level.py](examples/low_level.py) | raw requests and replies |
| [trading.py](examples/trading.py) | opens, protects and closes a small position, demo accounts only |

They read `MRPC_API_KEY` and
`TRADELOCKER_EMAIL`, `TRADELOCKER_PASSWORD`, `TRADELOCKER_SERVER`.
They show your accounts, let you choose a demo account and always disconnect.

**Ctrl+C.** `asyncio.run` turns Ctrl+C into a cancel, and your `finally` blocks run, also while you wait for the browser sign-in.
In the examples no new order is sent after that, the trading example tries once to close what it opened, the connection is closed, and you get a warning if a position
or a connection may still be open.

**Harder stops.** On SIGTERM and SIGHUP (Linux and macOS: the terminal was closed) the examples print the warnings first and then try to close everything within about 4 seconds.
Python does not run `finally` blocks when the process is killed (SIGKILL, task manager), and by default not on SIGTERM and SIGHUP:
copy the signal handling of [sign_in.py](examples/sign_in.py) into a program that runs as a service.
**On Windows, closing the console window ends Python at once:** nothing is closed and nothing is printed, so a position and the billed connection can stay open. Use Ctrl+C.

## Three layers

| Class | Use it for |
| :-- | :-- |
| `TradeLockerAccount` | every API call, one method each |
| `TradeLockerService` | `Decimal` values, symbol names, waiting for trade results |
| `TradeLockerSugar` | one-line trading: `buy_market_and_wait`, `protect`, `clear_protection`, `close`, `close_all` |

## Good to know

- **Quantities are units, not lots.** One standard lot of EURUSD is 100000 units.
- **A missing value means "not available", never zero.** `to_decimal` then returns `None`.
- **Use `decimal.Decimal` or `int` for numbers.** A `float` is refused.
- **A trading call is sent exactly once.** If its answer is lost you get `TradeOutcomeUnknown`. Call `resolve_outcome` and check your positions. Do not send the order again blindly.
- **`SUBMITTED` means "sent, result not known yet".** Call `wait_for_result` before you use a position id.
- **A cancelled task never loses a trade.** Cancelling (Ctrl+C, `asyncio.timeout`) while a trade is being sent raises `TradeOutcomeUnknown` with `stopped` True. Raise it again in your loop: a stopped program must not go on trading.
- **`position` of a result is the one the broker named for this order, never a guess.** Without a name it is `None`, and `candidates` lists what is new or different: it may belong to another trade.
- **On an account that nets positions, an order can change an older position.** Then `is_new` is False or `older_changed` is True. Close only the `filled` units, and leave its stop alone.
- **`COMPLETED` means "processing finished", not "fully filled".** Check the size of the position.
- A refused trade is an answer, not an exception: its state is `REJECTED` and `error_code` says why.
- TradeLocker history usually holds only the current broker session. Check `coverage`.
- Connecting again does not close the earlier connection. `connection_ids` lists the open ones.
- Every call stays on the connection that was current when you made it.
- Use one account object in one event loop.
- A slow loop gets the newest prices and lists of a stream, not a queue of old ones.
- Reads are retried up to twice when the service is briefly unavailable. Streams subscribe again by themselves until you stop them.
- Errors are `ApiException`. Its `code` holds a stable reason such as `TERMINAL_INSTANCE_NOT_FOUND`.

More in [docs](docs/index.md).

## Tests

```bash
pip install ./package
python -m unittest discover -s tests -v
```

The tests use a fake service inside the test process. They send nothing to the network.

## Links

- REST console: https://tl.mrpc.pro/apiui
- Portal and API keys: https://mrpc.pro/my

## License

[MIT](LICENSE)
