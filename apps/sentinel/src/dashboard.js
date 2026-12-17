const connection = document.querySelector("#connection");
    let token = "";
    let streamAbort;
    let authBlocked = false;
    let latestSnapshot;
    let peerPage = 0;
    let historyPoints = [];
    let activityEvents = [];
    const headers = () => token ? { Authorization: `Bearer ${token}` } : {};
    const checkResponse = (response, requestToken) => {
      if (!response.ok) {
        if ((response.status === 401 || response.status === 429) && requestToken === token) authBlocked = true;
        throw new Error(`status ${response.status}`);
      }
    };
    const renderHistory = () => {
      const metric = document.querySelector("#history-metric").value;
      const canvas = document.querySelector("#history-chart");
      const context = canvas.getContext("2d");
      context.clearRect(0, 0, canvas.width, canvas.height);
      const values = historyPoints.map((point, index) => {
        if (metric !== "message_rate" && metric !== "drop_rate") return point[metric];
        if (!index) return null;
        const key = metric === "message_rate" ? "eth_messages_received" : "relay_queue_drops";
        const previous = historyPoints[index - 1];
        const elapsed = point.timestamp - previous.timestamp;
        return point[key] == null || previous[key] == null || elapsed <= 0 || point[key] < previous[key] ? null : (point[key] - previous[key]) / elapsed;
      });
      const available = values.filter(value => value != null && Number.isFinite(value));
      const caption = document.querySelector("#history-caption");
      if (!available.length) { caption.textContent = "Not enough data for this metric."; return; }
      const max = Math.max(...available, 1);
      context.strokeStyle = "#63d297";
      context.lineWidth = 2;
      context.beginPath();
      let drawing = false;
      values.forEach((value, index) => {
        if (value == null || !Number.isFinite(value)) { drawing = false; return; }
        const x = index * canvas.width / Math.max(values.length - 1, 1);
        const y = canvas.height - value / max * (canvas.height - 4);
        if (drawing) context.lineTo(x, y); else context.moveTo(x, y);
        drawing = true;
      });
      context.stroke();
      caption.textContent = `Latest: ${available.at(-1).toFixed(2)} · chart maximum: ${max.toFixed(2)} · ${historyPoints.length} samples`;
    };
    const refreshHistory = async () => {
      if (authBlocked) return;
      try {
        const requestToken = token;
        const response = await fetch("/api/v1/history", { headers: headers(), cache: "no-store" });
        checkResponse(response, requestToken);
        historyPoints = await response.json();
        renderHistory();
      } catch (error) {
        document.querySelector("#history-caption").textContent = `History unavailable: ${error}`;
      }
    };
    document.querySelector("#history-metric").addEventListener("change", renderHistory);
    setInterval(refreshHistory, 5000);
    const renderActivity = () => {
      const filter = document.querySelector("#activity-filter").value.toLowerCase();
      const list = document.querySelector("#activity-list");
      const entries = activityEvents.filter(entry => `${entry.category} ${entry.message}`.toLowerCase().includes(filter));
      list.replaceChildren(...entries.map(entry => {
        const item = document.createElement("li");
        item.textContent = `${formatTimestamp(entry.timestamp)} [${entry.category}] ${entry.message}`;
        return item;
      }));
    };
    const refreshActivity = async () => {
      if (authBlocked) return;
      try {
        const requestToken = token;
        const response = await fetch("/api/v1/activity", { headers: headers(), cache: "no-store" });
        checkResponse(response, requestToken);
        activityEvents = await response.json();
        renderActivity();
      } catch (error) {
        document.querySelector("#activity-list").textContent = `Activity unavailable: ${error}`;
      }
    };
    document.querySelector("#activity-filter").addEventListener("input", renderActivity);
    setInterval(refreshActivity, 5000);
    const UNKNOWN = "—";
    document.addEventListener("click", event => {
      const tip = event.target.closest(".tip");
      document.querySelectorAll(".tip.open").forEach(element => { if (element !== tip) element.classList.remove("open"); });
      if (tip) tip.classList.toggle("open");
    });
    document.querySelectorAll(".tip").forEach(element => {
      element.setAttribute("aria-label", `${element.textContent}: ${element.dataset.tip}`);
    });
    const formatBytes = bytes => `${(bytes / 1048576).toFixed(1)} MiB`;
    const formatDuration = seconds => {
      const days = Math.floor(seconds / 86400), hours = Math.floor(seconds % 86400 / 3600);
      const minutes = Math.floor(seconds % 3600 / 60), secs = seconds % 60;
      return [days && `${days}d`, hours && `${hours}h`, minutes && `${minutes}m`, `${secs}s`].filter(Boolean).join(" ");
    };
    const formatTimestamp = seconds => seconds > 0 ? new Date(seconds * 1000).toISOString().replace("T", " ").replace(".000Z", " UTC") : UNKNOWN;
    const shortId = id => id.length > 20 ? `${id.slice(0, 10)}…${id.slice(-8)}` : id;

    const fillKeyValues = (id, rows) => {
      const table = document.createElement("table");
      table.className = "kv";
      rows.forEach(([label, value, tip, className]) => {
        const row = table.insertRow();
        const header = document.createElement("th");
        header.textContent = label;
        header.className = "tip";
        header.tabIndex = 0;
        header.dataset.tip = tip;
        header.setAttribute("aria-label", `${label}: ${tip}`);
        const cell = row.insertCell();
        cell.textContent = value;
        if (className) cell.className = className;
        row.prepend(header);
      });
      document.querySelector(id).replaceChildren(table);
    };

    const render = snapshot => {
      latestSnapshot = snapshot;
      const server = snapshot.server;
      fillKeyValues("#server", [
        ["State", server.state || UNKNOWN, "Overall health of the Sentinel process as reported by the control plane.", `state ${server.state === "healthy" ? "healthy" : "unhealthy"}`],
        ["Version", server.version, "Sentinel build version."],
        ["Uptime", formatDuration(server.uptime_seconds), "Time elapsed since this Sentinel process started."],
        ["Network ID", String(server.network_id), "DevP2P network ID the node is configured to join."],
        ["Genesis hash", server.genesis_hash, "Hash of the genesis block; peers on a different genesis are rejected.", "mono"],
        ["Peer-reported head", server.head_block.toLocaleString("en-US"), "Configured head or highest head reported by a peer; not a verified execution head."],
        ["Execution RPC head", server.execution_head ? server.execution_head.number.toLocaleString("en-US") : UNKNOWN, "Latest head from the configured trusted execution RPC."],
        ["Head block time", server.execution_head ? formatTimestamp(server.execution_head.timestamp) : UNKNOWN, "Timestamp of the execution RPC head block."],
        ["Head last checked", server.execution_head ? formatTimestamp(server.execution_head.observed_at) : UNKNOWN, "When the execution RPC head was last successfully read."],
        ["Execution RPC", !server.execution_rpc_configured ? "Not configured" : server.execution_rpc_error || (server.execution_head ? "OK" : "Waiting"), "Errors may indicate stale execution-head data."],
      ]);
      const discovery = snapshot.discovery;
      fillKeyValues("#discovery", [
        ["State", discovery.state, "Current state of the peer discovery service."],
        ["Candidate events", discovery.verified_candidates.toLocaleString("en-US"), "Accepted discovery events, not distinct peers."],
        ["Rejected candidates", discovery.rejected_candidates == null ? UNKNOWN : discovery.rejected_candidates.toLocaleString("en-US"), "Rejected discovery candidates, when available."],
      ]);
      const tx = snapshot.transactions;
      const count = value => value == null ? UNKNOWN : value.toLocaleString("en-US");
      fillKeyValues("#transactions", [
        ["Announcement messages", count(tx.announcement_messages), "NewPooledTransactionHashes messages received from peers."],
        ["Hashes announced", count(tx.hashes_announced), "Transaction hashes contained in those announcements."],
        ["Unique transactions", count(tx.unique_transactions), "Distinct transactions seen after deduplication."],
        ["Duplicate announcements", count(tx.duplicate_announcements), "Announcements for transactions already known; they are not fetched again."],
        ["Bodies received", count(tx.bodies_received), "Full transaction bodies received in response to fetch requests."],
        ["Fetch requests", count(tx.fetch_requests), "GetPooledTransactions requests sent to peers."],
        ["Requests served", count(tx.requests_served), "Requests from peers answered by Sentinel."],
        ["Relayed bodies", count(tx.relayed_bodies), "Transaction bodies scheduled for forwarding, not necessarily delivered."],
        ["Relayed announcements", count(tx.relayed_announcements), "Hash announcements scheduled for forwarding, not necessarily delivered."],
        ["Relay queue drops", count(tx.relay_queue_drops), "Relay messages dropped because a peer's outbound queue was full."],
        ["Cached transactions", count(tx.cached_transactions), "Transactions currently held in the local cache."],
        ["Pending relay data", tx.pending_relay_bytes == null ? UNKNOWN : formatBytes(tx.pending_relay_bytes), "Bytes queued for relay across all peers, waiting to be sent."],
      ]);
      fillKeyValues("#resources", [
        ["CPU usage", snapshot.resources.process_cpu_percent == null ? UNKNOWN : `${snapshot.resources.process_cpu_percent.toFixed(1)} %`, "CPU used by the Sentinel process, as a percentage of one core."],
        ["Resident memory", snapshot.resources.resident_memory_bytes == null ? UNKNOWN : formatBytes(snapshot.resources.resident_memory_bytes), "Physical memory (RSS) used by the Sentinel process."],
      ]);

      const allPeers = snapshot.peers || [];
      const pool = snapshot.pool;
      document.querySelector("#summary").textContent = `Connected: ${pool ? pool.active : allPeers.filter(peer => peer.state === "connected").length} · dialing: ${pool ? pool.dialing : UNKNOWN} · queued: ${pool ? pool.queued : UNKNOWN} · blocked: ${allPeers.filter(peer => peer.state === "blocked").length} · discovery: ${snapshot.discovery.state} · last update: ${new Date().toLocaleTimeString()}`;
      const filter = document.querySelector("#peer-filter").value.toLowerCase();
      const sort = document.querySelector("#peer-sort").value;
      const peers = allPeers.filter(peer => [peer.endpoint, peer.state, peer.client_id, peer.node_id].some(value => (value || "").toLowerCase().includes(filter))).sort((a, b) => (a[sort] || "").localeCompare(b[sort] || ""));
      const container = document.querySelector("#peer-table");
      if (container.contains(document.activeElement)) return;
      const pageCount = Math.max(1, Math.ceil(peers.length / 25));
      peerPage = Math.min(peerPage, pageCount - 1);
      document.querySelector("#peer-page").textContent = `Page ${peerPage + 1} of ${pageCount} · ${peers.length} matching`;
      document.querySelector("#peer-prev").disabled = peerPage === 0;
      document.querySelector("#peer-next").disabled = peerPage >= pageCount - 1;
      if (peers.length === 0) {
        container.textContent = "No matching connected or blocked peers.";
        return;
      }
      const table = document.createElement("table");
      const headerRow = table.createTHead().insertRow();
      [
        ["Endpoint", "Network address (IP:port) of the peer."],
        ["State", "Current session state of this peer."],
        ["Client", "Client software string announced by the peer in its Hello message."],
        ["ETH", "Negotiated eth protocol version with this peer."],
        ["Last activity", "Seconds since the last message was received from this peer."],
        ["Reconnects", "Number of reconnection attempts since the session was first scheduled."],
        ["Messages", "Number of DevP2P messages received from this peer."],
        ["Node ID", "Public key identifying the peer; hover a value to see it in full."],
        ["Actions", "Operator access is required."],
      ].forEach(([label, tip]) => {
        const header = document.createElement("th");
        header.textContent = label;
        header.className = "tip";
        header.tabIndex = 0;
        header.dataset.tip = tip;
        header.setAttribute("aria-label", `${label}: ${tip}`);
        headerRow.appendChild(header);
      });
      const body = table.createTBody();
      peers.slice(peerPage * 25, (peerPage + 1) * 25).forEach(peer => {
        const row = body.insertRow();
        const add = (text, className, tip) => {
          const cell = row.insertCell();
          cell.textContent = text;
          if (className) cell.className = className;
          if (tip) { cell.className = `${className || ""} tip`.trim(); cell.dataset.tip = tip; cell.tabIndex = 0; cell.setAttribute("aria-label", `${text}: ${tip}`); }
        };
        add(peer.endpoint, "mono");
        add(peer.state);
        add(peer.client_id || UNKNOWN, "", peer.client_id ? "Client software announced by the peer." : "No Hello received yet, so the client is unknown.");
        add(peer.eth_version ? `eth/${peer.eth_version}` : UNKNOWN);
        add(peer.last_activity_seconds_ago == null ? UNKNOWN : `${peer.last_activity_seconds_ago}s ago`, "num");
        add(peer.reconnect_attempts == null ? UNKNOWN : String(peer.reconnect_attempts), "num");
        add(peer.messages_received.toLocaleString("en-US"), "num");
        add(shortId(peer.node_id), "mono", peer.node_id);
        const actions = row.insertCell();
        const actionNames = peer.state === "blocked" ? ["reconnect", "unban"] : ["disconnect", "reconnect", "ban"];
        actionNames.forEach(action => {
          const button = document.createElement("button");
          button.type = "button";
          button.textContent = action;
          button.addEventListener("click", () => {
            if (!confirm(`${action} peer ${shortId(peer.node_id)}?`)) return;
            const payload = { action, node_id: peer.node_id };
            if (action === "ban") payload.ttl_seconds = 3600;
            peerAction(payload);
          });
          actions.appendChild(button);
        });
      });
      container.replaceChildren(table);
    };

    const refresh = async () => {
      if (authBlocked) return false;
      try {
        const requestToken = token;
        const response = await fetch("/api/v1/status", { cache: "no-store", headers: headers() });
        checkResponse(response, requestToken);
        render(await response.json());
        connection.textContent = "Snapshot loaded; waiting for live updates";
        connection.className = "state healthy";
        return true;
      } catch (error) {
        connection.textContent = `Control plane unavailable: ${error}`;
        connection.className = "state unhealthy";
        return false;
      }
    };
    const connect = async signal => {
      while (!signal.aborted && !authBlocked) {
        try {
          const requestToken = token;
          const response = await fetch("/api/v1/events", { headers: headers(), signal, cache: "no-store" });
          checkResponse(response, requestToken);
          const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
          let buffer = "";
          while (!signal.aborted) {
            const { value, done } = await reader.read();
            if (done) break;
            buffer = (buffer + value).replaceAll("\r\n", "\n");
            let end;
            while ((end = buffer.indexOf("\n\n")) !== -1) {
              const event = buffer.slice(0, end);
              buffer = buffer.slice(end + 2);
              if (event.startsWith("event: snapshot\n")) {
                const data = event.split("\n").find(line => line.startsWith("data: "));
                if (data) render(JSON.parse(data.slice(6)));
                connection.textContent = "Live updates connected";
                connection.className = "state healthy";
              } else if (event.startsWith("event: resync\n")) {
                refresh();
              }
            }
          }
        } catch (error) {
          if (!signal.aborted) {
            connection.textContent = `Live update stream interrupted: ${error}`;
            connection.className = "state unhealthy";
          }
        }
        if (!signal.aborted && !authBlocked) await new Promise(resolve => setTimeout(resolve, 3000));
      }
    };
    const reconnect = async () => {
      if (streamAbort) streamAbort.abort();
      authBlocked = false;
      streamAbort = new AbortController();
      const current = streamAbort;
      if (await refresh() && !current.signal.aborted) {
        refreshHistory();
        refreshActivity();
        connect(current.signal);
      }
    };
    document.querySelector("#authentication").addEventListener("submit", event => {
      event.preventDefault();
      const input = document.querySelector("#token");
      token = input.value;
      input.value = "";
      reconnect();
    });
    const peerAction = async payload => {
      const result = document.querySelector("#action-result");
      try {
        const response = await fetch("/api/v1/actions/peer", {
          method: "POST",
          headers: { ...headers(), "Content-Type": "application/json", "X-Sentinel-Action": "1" },
          body: JSON.stringify(payload),
        });
        result.textContent = `${response.status}: ${await response.text()}`;
        refresh();
      } catch (error) {
        result.textContent = `Request failed: ${error}`;
      }
    };
    document.querySelector("#add-peer").addEventListener("submit", event => {
      event.preventDefault();
      peerAction({ action: "add", enode: document.querySelector("#enode").value });
    });
    document.querySelector("#pause-discovery").addEventListener("click", () => peerAction({ action: "discovery", pause: true }));
    document.querySelector("#resume-discovery").addEventListener("click", () => peerAction({ action: "discovery", pause: false }));
    document.querySelector("#log-level").addEventListener("submit", async event => {
      event.preventDefault();
      const result = document.querySelector("#action-result");
      try {
        const response = await fetch("/api/v1/actions/log-level", {
          method: "POST",
          headers: { ...headers(), "Content-Type": "application/json", "X-Sentinel-Action": "1" },
          body: JSON.stringify({ level: document.querySelector("#level").value }),
        });
        result.textContent = `${response.status}: ${await response.text()}`;
      } catch (error) {
        result.textContent = `Request failed: ${error}`;
      }
    });
    document.querySelector("#peer-filter").addEventListener("input", () => { peerPage = 0; if (latestSnapshot) render(latestSnapshot); });
    document.querySelector("#peer-sort").addEventListener("change", () => { peerPage = 0; if (latestSnapshot) render(latestSnapshot); });
    document.querySelector("#peer-prev").addEventListener("click", () => { peerPage--; if (latestSnapshot) render(latestSnapshot); });
    document.querySelector("#peer-next").addEventListener("click", () => { peerPage++; if (latestSnapshot) render(latestSnapshot); });
    document.querySelector("#shutdown").addEventListener("click", async () => {
      if (!confirm("Request graceful shutdown of Sentinel?")) return;
      const result = document.querySelector("#action-result");
      try {
        const response = await fetch("/api/v1/actions/shutdown", {
          method: "POST",
          headers: { ...headers(), "Content-Type": "application/json", "X-Sentinel-Action": "1" },
          body: "{}",
        });
        document.querySelector("#export").addEventListener("click", () => {
          if (!latestSnapshot) {
            document.querySelector("#action-result").textContent = "No snapshot available.";
            return;
          }
          const url = URL.createObjectURL(new Blob([JSON.stringify(latestSnapshot, null, 2)], { type: "application/json" }));
          const link = document.createElement("a");
          link.href = url;
          link.download = "sentinel-snapshot.json";
          link.click();
          URL.revokeObjectURL(url);
        });
        result.textContent = `${response.status}: ${await response.text()}`;
      } catch (error) {
        result.textContent = `Request failed: ${error}`;
      }
    });
    reconnect();
