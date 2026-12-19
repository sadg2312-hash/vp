# Karasu Stability — VPS deployment

This ZIP includes the full application and a VPS installer. The installer has been syntax-checked and the Python modules compile; it has not yet been exercised on a real VPS.

## Install

Use a fresh Ubuntu 22.04/24.04 or Debian 12 VPS. Upload and extract the complete ZIP on the VPS, enter the extracted `mmmddd-main` directory, then run:

```bash
sudo bash install.sh
```

Enter a domain when prompted. Before doing so, point its DNS A record to the VPS and ensure inbound ports 80 and 443 are reachable. The installer configures Nginx as a reverse proxy, forwards WebSocket headers and the client IP, and requests a Let's Encrypt certificate. Leave the domain blank only for a temporary HTTP test on port 8000; do not use that mode for public production traffic.

The app runs with one Uvicorn worker on 127.0.0.1:8000 behind Nginx. One worker is intentional because active sessions and connection accounting are held in process memory. `PANEL_IP_TRUSTED_HOPS=1` is set because the app is behind one local reverse proxy.

## Management

The installer places the manager at `/usr/local/bin/karasu`:

```bash
sudo karasu
```

Or use `systemctl status|restart karasu` and `journalctl -u karasu -f`.

## Persistence

SQLite database and `secret.key` are stored in `/opt/karasu/data`, owned by the dedicated `karasu` service account. They persist across restarts and installer reruns. Back up both together; the manager has a backup option.

## Important notes

- The supplied code implements VLESS/Trojan WebSocket and XHTTP handling itself. This installer does not add Xray-core because it is not currently a dependency/runtime component in this repository.
- This is an initial VPS deployment path. Validate client connectivity, subscription links, usage accounting, master/node reporting, Telegram bot behavior and restore procedures on a test VPS before migrating live users.
- The service runs as a dedicated unprivileged Linux account, with only `/opt/karasu/data` writable. It uses one worker to avoid splitting in-memory connection state.
- The ZIP install does not have automatic GitHub updates until these deployment files and code changes are committed to the repository. Use a newer ZIP and rerun `install.sh` for an update. Back up first.
