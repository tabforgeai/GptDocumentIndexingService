# Setting up Milvus on Windows with Docker Desktop

Milvus is the vector database used by DocGPT to store and search document embeddings. This guide walks you through installing it on a Windows machine using Docker Desktop.

> This setup is shared between the **DocGPT Indexing Service** and the **DocGPT Search Service**. You only need to do this once.

---

## Step 1 — Install Docker Desktop

1. Download Docker Desktop from [https://www.docker.com/products/docker-desktop](https://www.docker.com/products/docker-desktop)
2. Run the installer and follow the prompts.
3. When asked, enable the **WSL 2 backend** (recommended).
4. Restart your computer when prompted.
5. After restart, open Docker Desktop and wait until it shows **"Engine running"** in the bottom-left corner.

---

## Step 2 — Download the Milvus startup script

Open **PowerShell** (no admin rights needed) and run:

```powershell
Invoke-WebRequest -Uri "https://github.com/milvus-io/milvus/releases/download/v2.4.0/milvus-standalone-docker-compose.yml" -OutFile "docker-compose.yml"
```

This downloads a `docker-compose.yml` file into your current folder.

---

## Step 3 — Start Milvus

In the same PowerShell window, run:

```powershell
docker compose up -d
```

Docker will download the required images (this may take a few minutes on the first run) and start three containers:

| Container       | Role                              |
|-----------------|-----------------------------------|
| `milvus-etcd`   | Stores Milvus metadata            |
| `milvus-minio`  | Stores vector data on disk        |
| `milvus-standalone` | The Milvus server itself      |

---

## Step 4 — Verify Milvus is running

```powershell
docker ps
```

You should see all three containers with status `Up`. Milvus listens on port **19530**.

To do a quick health check:

```powershell
curl http://localhost:9091/healthz
```

Expected response: `OK`

---

## Step 5 — Configure DocGPT services

In the `config.properties` of both the Indexing Service and the Search Service, set:

```properties
milvus.host=localhost
milvus.port=19530
```

If Milvus runs on a **different machine** on your network, replace `localhost` with that machine's IP address. You will also need to allow port 19530 through the firewall on the Milvus machine:

```powershell
# Run as Administrator on the machine where Milvus is installed
New-NetFirewallRule -DisplayName "Allow Milvus 19530" -Direction Inbound -Protocol TCP -LocalPort 19530 -Action Allow
```

---

## Stopping and starting Milvus

**Stop** (data is preserved):
```powershell
docker compose stop
```

**Start again**:
```powershell
docker compose start
```

**Stop and remove all data** (full reset):
```powershell
docker compose down -v
```

---

## Auto-start on Windows boot (optional)

Docker Desktop can be configured to start automatically with Windows:

1. Open Docker Desktop settings (gear icon, top right)
2. Go to **General**
3. Enable **"Start Docker Desktop when you sign in to your computer"**

Milvus containers set to `restart: unless-stopped` in the compose file will start automatically with Docker Desktop.

---

## Troubleshooting

**Docker Desktop won't start — WSL 2 error**
- Open PowerShell as Administrator and run:
  ```powershell
  wsl --update
  ```
- Then restart Docker Desktop.

**Port 19530 already in use**
- Check what is using the port:
  ```powershell
  netstat -ano | findstr :19530
  ```
- Stop the conflicting process or change Milvus to use a different port in `docker-compose.yml`.

**Milvus container keeps restarting**
- Check logs:
  ```powershell
  docker logs milvus-standalone
  ```
- Most commonly caused by insufficient memory. Milvus standalone requires at least **4 GB of free RAM**.
