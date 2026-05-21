# DocGPT — Document Indexing Service

Watches a local or network folder, parses documents, and stores them as semantic embeddings in [Milvus](https://milvus.io/) for use with the [DocGPT Search Service](https://github.com/your-org/GptDocSearchService).

## How it works

1. On startup, scans the configured folder and indexes any new or changed documents.
2. Continues watching for changes — new files are indexed automatically; deleted files are removed from the index.
3. Indexed content is stored in Milvus as vector embeddings, ready for semantic search.

## Supported file types

| Format | Extension |
|--------|-----------|
| PDF    | `.pdf`    |
| Word   | `.docx`   |
| Text   | `.txt`    |

## Prerequisites

- **Milvus** running and reachable (see [Setting up Milvus on Windows with Docker](https://github.com/tabforgeai/DokumentaGPT/blob/main/docs/milvus-docker-windows.md))
- For local folder monitoring: any local drive
- For network/mapped drives: set `indexing.storage.type=NETWORK_DRIVE` in config

## Installation

Download the installer for your platform from the [Releases](../../releases) page.

| Platform       | File                                    |
|----------------|-----------------------------------------|
| Windows        | `DocGPT-Indexing-1.0.0.exe`            |
| Ubuntu / Debian| `docgpt-indexing_1.0.0_amd64.deb`     |
| Rocky / RHEL   | `docgpt-indexing-1.0.0-1.x86_64.rpm`  |

### Windows

Run the `.exe` installer. The service is installed to `C:\Program Files\DocGPT-Indexing\` by default.

### Debian / Ubuntu

```bash
sudo dpkg -i docgpt-indexing_1.0.0_amd64.deb
```

### Rocky Linux / RHEL / CentOS

```bash
sudo dnf install ./docgpt-indexing-1.0.0-1.x86_64.rpm
```

> On Rocky Linux, the installer may require `libX11` and `alsa-lib` (headless AWT dependencies for PDF parsing):
> ```bash
> sudo dnf install libX11 alsa-lib
> ```

## Configuration

Before starting the service, edit `config.properties`:

| Platform  | Location                                              |
|-----------|-------------------------------------------------------|
| Windows   | `C:\Program Files\DocGPT-Indexing\app\config.properties` |
| Linux DEB | `/opt/docgpt-indexing/lib/app/config.properties`     |
| Linux RPM | `/opt/docgpt-indexing/lib/app/config.properties`     |

```properties
# Milvus connection
milvus.host=localhost
milvus.port=19530
collection.name=document_chunks

# Folder to index
indexing.root.folder=C:/Documents

# Set to true to index existing files on first startup
indexing.process.existing=true

# LOCAL_DRIVE (WatchService) or NETWORK_DRIVE (polling)
indexing.storage.type=LOCAL_DRIVE

# Polling interval in milliseconds (NETWORK_DRIVE only)
indexing.network.poll.interval=30000
```

Restart the service after any configuration change.

## Starting the service

### Windows

Launch `DocGPT-Indexing` from the Start menu, or run:
```
"C:\Program Files\DocGPT-Indexing\DocGPT-Indexing.exe"
```

### Linux

```bash
/opt/docgpt-indexing/bin/docgpt-indexing
```

## Logs

| Platform  | Log location                                          |
|-----------|-------------------------------------------------------|
| Windows   | `C:\Program Files\DocGPT-Indexing\logs\gpt-indexing.log` |
| Linux     | `/opt/docgpt-indexing/bin/logs/gpt-indexing.log`     |

## Local vs. Network drives

| Setting         | Mechanism                  | Use case                              |
|-----------------|----------------------------|---------------------------------------|
| `LOCAL_DRIVE`   | Java WatchService (events) | Local disk, USB drives                |
| `NETWORK_DRIVE` | Polling (configurable interval) | SMB/CIFS shares, NAS, mapped drives |

## Related

- [DocGPT Search Service](https://github.com/tabforgeai/GptDocSearchService) — REST API for querying indexed documents
- [DokumentaGPT](https://github.com/tabforgeai/DokumentaGPT) — umbrella repo with Milvus setup and system overview

## License

Apache License 2.0 — see [LICENSE](LICENSE).
