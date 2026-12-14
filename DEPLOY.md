# Deploying Trading Hub

The page address is kept out of this repo on purpose. Ask the server admin for it.
Every push to `main` goes there by itself (GitHub Actions, `.github/workflows/deploy.yml`).

## How a visit is protected
1. A browser login box (the team's shared dashboard login) in front of the page.
2. Then the Hub's own admin token (key icon in the page).

The Hub runs strategy code, so both must stay private. The app runs in a locked container: no root, read-only files,
768 MB memory and 0.75 CPU limit, and it cannot see the server's other files.

## One-time setup on GitHub (the repo owner does this)
1. Repo → **Settings → Secrets and variables → Actions → New repository secret**.
2. Add three secrets, with the values from the private folder:
   - `DEPLOY_SSH_KEY`: the whole text of the file `deploy-key` (first and last lines included)
   - `DEPLOY_HOST`: the text in `deploy-host.txt`
   - `DEPLOY_KNOWN_HOSTS`: the text in `known_hosts.txt`
3. Then delete the `deploy-key` file from the PC and chat. The matching public key is already on the server, and it can only run the deploy script.

## What to put in the repo
- The app files at the top level: `app.py`, `engine.py`, `requirements.txt`, `static/`, `examples/`, `README.md`.
- This file and `.github/workflows/deploy.yml`, and `.gitignore`.
- **Never** commit `.env` or `signals.db` (`.gitignore` blocks them). Keys live only on the server.

## Data sources
| Source | How it gets its data |
|---|---|
| Binance spot and futures | Through the server's own tunnel (this server's country is refused by Binance directly). No key needed. |
| Alpaca stock, crypto, option | Paper keys kept on the server. |
| Tiger stock | From a separate read-only candle service on the server, which gets them from the server's shared market-data service. The Hub never sees any Tiger login. Stocks only; timeframes 1m, 5m, 15m, 30m, 1h, 1d. |
| Demo | Built-in random data. |

## Settings and keys (server only)
`/opt/tradinghub/.env` on the server holds the admin token and the Alpaca keys. A push never changes it.
After editing it, run `docker compose -f /opt/tradinghub/docker-compose.yml up -d --force-recreate --no-deps hub`.
The compose file, the container limits and the tunnels are the server's own: changing them in the repo has no effect.

## Good to know
- The strategies and their sent-signal history are saved in a Docker volume (`tradinghub_hubdata`) and survive deploys.
- A failed build keeps the old version running. Logs: `docker logs tradinghub`.
- If Binance or Tiger candles stop loading, ask the server admin to check the tunnel and candle containers
  (`tradinghub-binance-spot`, `tradinghub-binance-futures`, `tradinghub-tiger-bars`).
- Tiger candles are limited to a small number of requests a minute because the Tiger login is shared with other programs.
