# Deploying the live demo

One small server runs everything with Docker Compose, on Oracle Cloud's Always Free tier. Only
Caddy, the web server, can be reached from the internet. Why it's built this way:
[decisions 76 to 81](decisions.md).

```
internet ──443──▶ Caddy ──┬── /               the dashboard            password
                          ├── /api/*          intelligence (Python)    password
                          ├── /link/*         ingestion (Go)           password
                          └── /webhooks/plaid ingestion (Go)           Plaid's signature
                              Postgres, Redpanda: no way in from outside
```

## 1. Create the server

In the Oracle Cloud console, **Compute → Instances → Create instance**:

| Setting | Value |
|---|---|
| Image | Canonical Ubuntu 24.04 |
| Shape | Ampere, `VM.Standard.A1.Flex`, **2 OCPUs, 4 GB** |
| Network | Create a new VCN with a public subnet; assign a public IPv4 address |
| SSH keys | Generate a pair and save the private key |
| Boot volume | 50 GB |

Always Free covers 2 OCPUs and 12 GB in total
([Oracle's page](https://docs.oracle.com/en-us/iaas/Content/FreeTier/resourceref.htm), checked
December 2026). 4 GB is on purpose: Oracle may take back a free server whose CPU, network *and*
memory all stay under 20% for a week, and on a larger one this would use too little.

If it says **Out of capacity**, try another availability domain, or again later.

Then open the two web ports: **Networking → your VCN → Security Lists → Default → Add Ingress
Rules**, source `0.0.0.0/0`, TCP, destination ports `80,443`.

## 2. Give it a name

On [duckdns.org](https://www.duckdns.org), add a name and set its IP to the server's public IP.
HTTPS needs a name, not only an address.

## 3. Prepare the server

```bash
ssh -i <your-private-key> ubuntu@<public IP>
```

Swap first, because compiling the Go service needs about 3 GB:

```bash
sudo fallocate -l 4G /swapfile && sudo chmod 600 /swapfile && sudo mkswap /swapfile && sudo swapon /swapfile && echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
```

```bash
sudo apt-get update && sudo apt-get install -y git docker.io docker-compose-v2 docker-buildx && sudo usermod -aG docker ubuntu
```

Log out and in again, so the `docker` group applies. Then:

```bash
git clone https://github.com/Vishwaspatel2401/LedgerSignal.git
```

## 4. Settings

```bash
cd ~/LedgerSignal/deploy && cp .env.example .env && chmod 600 .env && nano .env
```

[.env.example](../deploy/.env.example) says what each one is and how to make it. Keep a copy of
`ENCRYPTION_KEY` somewhere else: without it, a backup's linked banks can't be used.

Before adding the Claude key, set a monthly spend limit in the Claude Console. That limit is what
stops spending; the limits in the app only slow it down.

## 5. Start it

The first build takes several minutes.

```bash
docker compose up -d --build --wait
```

```bash
./smoke-test.sh https://<your name>.duckdns.org demo
```

Add the demo customer's history and today's purchases. This also checks that Plaid's webhook
reaches the server; it says so if it doesn't.

```bash
./nightly.sh
```

Then open the site.

## 6. Every night

```bash
(crontab -l 2>/dev/null; echo '0 12 * * * $HOME/LedgerSignal/deploy/nightly.sh >> $HOME/LedgerSignal/deploy/nightly.log 2>&1') | crontab -
```

At 12:00 UTC, early morning in the US, it backs up the database, then adds the day's purchases.
The server's clock is UTC, and by noon it's the same date everywhere in the US; Plaid refuses
dates in the future. The last line of `nightly.log` is `nightly: ok`, or says what failed. A night
that was missed is filled in by the next one.

## Looking after it

Run these in `~/LedgerSignal/deploy`.

| To | Run |
|---|---|
| Update to the latest code | `git pull && docker compose up -d --build --wait` |
| See what's running | `docker compose ps` |
| Read a service's log | `docker compose logs --tail 100 ingestion` |
| Go back to a backup | `./restore.sh backups/<file>` |
| Free disk after many updates | `docker image prune` |
| Check memory is above 20% | `free -m` |

**Start the demo customer over.** The risk rules get used to large purchases, so after about 20
weeks of data fewer are flagged. This makes the next nightly run link a new customer, with fresh
history. The old one stays.

```bash
docker compose exec postgres psql -U ledgersignal -c "UPDATE items SET demo = false"
```

## If the site can't be reached

1. `docker compose ps`: is everything `healthy`?
2. `docker compose logs caddy`: a certificate error means the name doesn't point at the server, or
   port 80 is closed. Let's Encrypt checks both.
3. From your own computer, `curl -I http://<public IP>`. If it hangs, the security list in step 1
   is missing. If it says "no route to host", the server's own firewall refused it. Docker normally
   opens its ports there itself; `sudo systemctl restart docker` makes it do so again.

## Try it on a laptop

It's the same file. In `.env` use `SITE_DOMAIN=localhost`, and add an empty `PLAID_WEBHOOK_URL=`
because Plaid can't reach a laptop; syncs are then queued directly. Caddy signs its own
certificate for `localhost`, so the browser shows a warning. CI does this on every pull request,
on the same kind of processor as the server.

## What this doesn't do

- **Survive losing the server.** The backups are on the same disk, so they undo a mistake, not a
  lost machine. The data is made up and can be created again.
- **Tell anyone when it breaks.** Failures are in the logs; nothing sends a message.
- **Update without a pause.** An update restarts the services. Nothing is lost: syncs and events
  wait in Postgres.
