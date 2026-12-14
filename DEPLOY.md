# Deploying Trading Hub

The page address is kept out of this repo on purpose. Ask the server admin for it.
Every push to `main` goes there by itself (GitHub Actions, `.github/workflows/deploy.yml`).

## How a visit is protected
1. A browser login box (user `tradinghub`) in front of the page.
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

## Settings and keys (server only)
`/opt/tradinghub/.env` on the server holds the admin token and the Alpaca keys. A push never changes it.
To add the Alpaca keys later, ask the server admin to fill `ALPACA_KEY_ID` and `ALPACA_SECRET_KEY` there and run
`docker compose -f /opt/tradinghub/docker-compose.yml up -d --force-recreate`.

## Good to know
- Binance blocks this server's country for futures. Spot works through a public mirror; futures data will not load.
- The strategies and their sent-signal history are saved in a Docker volume (`tradinghub_hubdata`) and survive deploys.
- A failed build keeps the old version running. Logs: `docker logs tradinghub`.
- The server's compose file and limits are the server's own: changing them in the repo has no effect.
