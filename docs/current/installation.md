# Installation & App Setup

Duckle is a lightweight desktop app that runs entirely on your local machine. Because it does not run in the cloud, there are no remote servers to configure, and all your work remains completely secure.

---

## 1. Running the Desktop Application

Download the application package for your operating system:

* **Windows**: Double-click `Duckle-windows-x64.exe` (`Duckle-windows-arm64.exe` on Arm). It is the app itself, with nothing to install.
  * *Unsigned App Warning*: Windows SmartScreen may block launch. Click **"More info"** and then select **"Run anyway"**. **Smart App Control** has no "Run anyway": see [Troubleshooting](../../README.md#troubleshooting).
  * *With Scoop*: `scoop install https://raw.githubusercontent.com/slothflowlabs/duckle/main/packaging/scoop/duckle.json` installs it with a Start menu entry and a `duckle` command; `scoop update duckle` takes it to each new release.
* **macOS**: In Terminal, run `chmod +x Duckle-macos-arm64 && ./Duckle-macos-arm64` (Apple Silicon; the Intel build is `Duckle-macos-x64`).
  * *Unsigned App Warning*: the first time, macOS says it could not verify the app. Open **System Settings > Privacy & Security**, scroll down, click **Open Anyway**, then **Open** when the warning comes back. Or clear the download's quarantine flag first: `xattr -d com.apple.quarantine Duckle-macos-arm64`. Right-click > **Open** no longer does this since macOS 15.
* **Linux**: Ensure WebKitGTK (`libwebkit2gtk-4.1-0`) is installed on your package manager, then run `chmod +x Duckle-linux-x64 && ./Duckle-linux-x64` (`Duckle-linux-arm64` on Arm).

---

## 2. Guided Startup Setup Modal

The first time you open Duckle, the **Engine Setup Modal** will appear to help download the necessary engine tools:

1. **DuckDB Database Engine (Required)**
   * **Visual Action**: Click the **Install** button.
   * **Role**: Powers all the SQL compilations, database attachments, schema reads, and file execution processes.
   * **Size**: ~30 MB (plus extension libraries).
   * **Estimated Time**: ~30 seconds.
2. **Duckie AI Assistant (Optional)**
   * **Visual Action**: Click the **Install** button.
   * **Role**: Downloads the **Qwen 2.5 Coder 1.5B** local AI model weights and its runner. This activates the chat window sidebar for offline pipeline generation.
   * **Size**: ~1.1 GB.
   * **Estimated Time**: 5-10 minutes depending on your internet connection.

> [!TIP]
> If you ever need to redownload these engines or reset their installation status, close Duckle, navigate to your platform's configuration folder (Windows: `%APPDATA%\io.duckle.app\engines\`), delete the contents, and launch the application again.

---

## 3. Selecting a Workspace Folder

After setting up the engines, the **Workspace Picker Modal** will ask you to select a folder on your local drive. 

* Click **"Browse / Select Folder"** to open your operating system's native folder dialog.
* Select an empty directory or choose an existing Duckle workspace.

### What is inside the Workspace Folder?
Your workspace is organized into simple, human-readable files that make version control easy:
* **`pipelines/`**: Stores your canvas designs as JSON files. You can save, copy, or rename these in your operating system's file manager.
* **`connections/`**: Holds saved logins and API keys. Sensitive properties are automatically encrypted with a workspace-specific key.
* **`contexts/`**: Contains environment configurations (such as different file paths for Developer and Production modes).
* **`routines/`**: Holds custom SQL files you can reference inside canvas nodes.
* **`documents/`**: A folder for markdown notes that you can read inside the app.
* **`schedules.json`**: Keeps track of active background timers.
* **`run-history/`**: Stores visual execution reports, status metrics, and row count audits for every run.

---

## 4. Running the Web Editor in Docker

The same editor runs in a browser from a container, for a team or a server. The image is published at `ghcr.io/slothflowlabs/duckle-web`, so nothing has to be built. Save this as `docker-compose.yml` in an empty folder:

```yaml
services:
  duckle-web:
    image: ghcr.io/slothflowlabs/duckle-web:latest
    # environment:
    #   - DUCKLE_CONSOLE_TOKEN=replace-with-a-strong-token
    ports:
      - "127.0.0.1:8080:8080"
    volumes:
      - ./workspace:/workspace
    restart: unless-stopped
```

Then, in that folder:

```sh
docker compose up -d     # pull the image and start it
docker compose logs      # read the setup code it printed
```

The first time it starts it has no accounts, so it prints a one-time **setup code**. Within 15 minutes, open `http://127.0.0.1:8080/setup`, enter your name and the code, and keep the key it shows: you sign in with it, and it is shown only once. After 15 minutes, `docker compose restart` prints a new code. To skip setup, set `DUCKLE_CONSOLE_TOKEN` instead and sign in with that; images up to `v0.9.2` have no setup page in the editor, so they need it.

* **Your work** lives in `./workspace` on the host: pipelines, connections, run history and accounts. Everything you make is in that folder, so the container can be removed and started again without losing any of it. The server runs as the folder's owner; a folder that root owns, such as one Docker has just created, is handed to the image's own `duckle` user first.
* **The port** is the left half of `127.0.0.1:8080:8080`: change `8080` there to use another. Keep `127.0.0.1` until the editor is behind a reverse proxy with HTTPS.
* **Versions**: `:latest` follows the main branch. To stay on a release, use its tag, `:v0.9.2` for example.
* **Updating**: `docker compose pull && docker compose up -d`. **Logs**: `docker compose logs -f`. **Stopping**: `docker compose down`, which leaves `./workspace` as it is.
* **The image is built for x86-64.** Docker Desktop on an Apple Silicon Mac runs it emulated; an Arm Linux host needs emulation set up, or a local build.

To build the image from a checkout of the repository instead, run `docker compose -f docker-compose.web.yml up -d --build` from its root.

**Behind a corporate proxy**, Docker itself needs the proxy to pull the image: set it in Docker Desktop's settings (**Resources > Proxies**), or for the daemon on Linux in a systemd drop-in with `HTTP_PROXY` and `HTTPS_PROXY`. Inside the container, Duckle's REST and cloud API calls use `HTTPS_PROXY` too, or `DUCKLE_HTTPS_PROXY` to set one for Duckle alone: add it under `environment`. They do not read `NO_PROXY`.

To run the scheduler and the console as a server rather than the editor, see [Running Duckle on a Server](server-deployment.md) and the recipes on [duckle.org/deploy](https://duckle.org/deploy.html).
