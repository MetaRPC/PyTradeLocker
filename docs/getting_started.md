# Getting started

## Install

Python 3.10 or newer. Install from the repository:

```bash
pip install "git+https://github.com/MetaRPC/PyTradeLocker.git#subdirectory=package"
```

## API key

Get a key at [mrpc.pro/my](https://mrpc.pro/my). Pass it as `api_key`, or set the environment variable `MRPC_API_KEY`.

## Trial

Without a key the SDK sends `TRIAL`, and `account.is_trial` is True.

* A trial lasts about 15 minutes and allows 3 connections per sign-in.
* The service chooses the connection ids. An id of your own is ignored.
* Treat the connection id and the sign-in address as secrets.
* Never trade unattended with a trial: the connection ends while your positions stay open.

## Sign in

```python
async with TradeLockerAccount() as account:
    await account.authenticate_with_password(email, password, server)
```

The password is sent once and the SDK does not keep it. Keep `account.grant_id` (a secret) to connect next time without a new sign-in:
`await account.connect(account_id, grant_id)`.

## Choose an account and connect

`account.accounts` lists the accounts of this sign-in: number, name, currency, live or demo. Show them and let the user choose one. The list may be empty.

```python
try:
    await account.connect(chosen.account_id)
    summary = await account.account_summary()
    print(to_decimal(summary.balance), summary.currency)
finally:
    for connection_id in account.connection_ids:
        await account.disconnect(connection_id=connection_id)
```

!!! danger "Billing"
    A connection is billed from `connect` until `disconnect`. The first hour is the minimum.
    `close()`, leaving `async with` and ending the program do not stop it. A forgotten connection costs money until your balance is used up.

`connect` fills `account.id`, the connection id. Keep it private.

* Every call uses the connection that was current when you made the call. A later `connect` never moves a running call, stream or helper to another account.
* Connecting again does not close the earlier connection. `account.connection_ids` lists all that are open, or may be open.
* When the answer of `connect` is lost, call it again with the same account. It sends the same id, so there is no second connection. (A trial ignores this.)
* Pass your own GUID as `id` to the constructor to use the same connection id on every run. One id belongs to one account.

`disconnect` closes the connection. Open positions and orders stay at the broker.
