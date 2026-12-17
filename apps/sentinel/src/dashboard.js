const connection = document.querySelector("#connection");
    let token = "";
    let streamAbort;
    let authBlocked = false;
    let latestSnapshot;
    let peerPage = 0;
    let historyPoints = [];
    let activityEvents = [];
    let historyRequest;
    let activityRequest;
    let activityUpdatedAt;
    let chartPoints = [];
    let selectedChartTimestamp = null;
    let historyError = "";
    const headers = () => token ? { Authorization: `Bearer ${token}` } : {};
    const checkResponse = (response, requestToken) => {
      if (!response.ok) {
        if ((response.status === 401 || response.status === 429) && requestToken === token) authBlocked = true;
        throw new Error(`status ${response.status}`);
      }
    };
    const renderHistory = () => {
      const metric = document.querySelector("#history-metric").value;
      const range = Number(document.querySelector("#history-range").value);
      const canvas = document.querySelector("#history-chart");
      const context = canvas.getContext("2d");
      const left = 80, right = canvas.width - 22, top = 18, bottom = canvas.height - 42;
      const unit = { connected_peers: "peers", message_rate: "messages/s", drop_rate: "drops/s", cpu_percent: "%", resident_memory_bytes: "MiB" }[metric];
      context.clearRect(0, 0, canvas.width, canvas.height);
      const latest = historyPoints.at(-1)?.timestamp;
      const start = latest - range;
      const points = historyPoints.map((point, index) => {
        let value = point[metric];
        if (metric === "message_rate" || metric === "drop_rate") {
          const previous = historyPoints[index - 1];
          const key = metric === "message_rate" ? "eth_messages_received" : "relay_queue_drops";
          const elapsed = previous ? point.timestamp - previous.timestamp : 0;
          value = !previous || point[key] == null || previous[key] == null || elapsed <= 0 || point[key] < previous[key]
            ? null : (point[key] - previous[key]) / elapsed;
        } else if (metric === "resident_memory_bytes" && value != null) {
          value /= 1048576;
        }
        return { timestamp: point.timestamp, value };
      });
      const visible = points.filter(point => Number.isFinite(point.timestamp) && point.timestamp >= start && point.timestamp <= latest);
      const available = visible.filter(point => point.value != null && Number.isFinite(point.value));
      const caption = document.querySelector("#history-caption");
      const pointInfo = document.querySelector("#history-point");
      chartPoints = [];
      if (!available.length) {
        caption.textContent = `Not enough data for this metric.${historyError}`;
        pointInfo.textContent = "No sample available.";
        selectedChartTimestamp = null;
        return;
      }
      const max = Math.max(...available.map(point => point.value), 0);
      const roughStep = (max || 1) / 4;
      const magnitude = 10 ** Math.floor(Math.log10(roughStep));
      const fraction = roughStep / magnitude;
      let step = (fraction <= 1 ? 1 : fraction <= 2 ? 2 : fraction <= 5 ? 5 : 10) * magnitude;
      if (metric === "connected_peers") step = Math.max(1, step);
      const yMax = step * 4;
      const precision = Math.min(20, Math.max(2, -Math.floor(Math.log10(step))));
      const formatter = new Intl.NumberFormat("en-US", { maximumFractionDigits: precision });
      const valueText = value => formatter.format(value);
      context.font = "13px system-ui, sans-serif";
      context.fillStyle = "#b8c8d8";
      context.strokeStyle = "#39495a";
      context.textAlign = "right";
      context.textBaseline = "middle";
      for (let tick = 0; tick <= 4; tick++) {
        const y = bottom - tick * (bottom - top) / 4;
        context.beginPath();
        context.moveTo(left, y);
        context.lineTo(right, y);
        context.stroke();
        context.fillText(valueText(step * tick), left - 8, y);
      }
      context.textAlign = "left";
      context.textBaseline = "top";
      context.fillText(unit, left, 1);
      for (let tick = 0; tick <= 4; tick++) {
        const x = left + tick * (right - left) / 4;
        const time = new Date((start + tick * range / 4) * 1000).toISOString().slice(11, 19);
        context.textAlign = tick === 0 ? "left" : tick === 4 ? "right" : "center";
        context.fillText(time, x, bottom + 8);
      }
      context.textAlign = "right";
      context.fillText("UTC", right, bottom + 25);
      context.strokeStyle = "#63d297";
      context.lineWidth = 1.5;
      context.beginPath();
      let drawing = false;
      visible.forEach((point, index) => {
        if (point.value == null || !Number.isFinite(point.value)) { drawing = false; return; }
        const x = left + (point.timestamp - start) / range * (right - left);
        const y = bottom - point.value / yMax * (bottom - top);
        if (drawing) context.lineTo(x, y); else context.moveTo(x, y);
        const next = visible[index + 1];
        const isolated = !drawing && (!next || next.value == null || !Number.isFinite(next.value));
        drawing = true;
        chartPoints.push({ ...point, x, y, isolated });
      });
      context.stroke();
      context.fillStyle = "#63d297";
      for (const point of chartPoints.filter(point => point.isolated)) {
        context.beginPath();
        context.arc(point.x, point.y, 3, 0, 2 * Math.PI);
        context.fill();
      }
      const selectedChartIndex = chartPoints.findIndex(point => point.timestamp === selectedChartTimestamp);
      if (selectedChartIndex >= 0) {
        const point = chartPoints[selectedChartIndex];
        context.strokeStyle = "#b8c8d8";
        context.setLineDash([4, 4]);
        context.beginPath();
        context.moveTo(point.x, top);
        context.lineTo(point.x, bottom);
        context.stroke();
        context.setLineDash([]);
        context.fillStyle = "#63d297";
        context.beginPath();
        context.arc(point.x, point.y, 4, 0, 2 * Math.PI);
        context.fill();
        pointInfo.textContent = `${formatTimestamp(point.timestamp)} · ${valueText(point.value)} ${unit}`;
      } else {
        selectedChartTimestamp = null;
        pointInfo.textContent = "Hover, tap or use arrow keys to inspect a sample.";
      }
      caption.textContent = `Latest available: ${valueText(available.at(-1).value)} ${unit} · ${available.length} sample${available.length === 1 ? "" : "s"} · times in UTC${historyError}`;
    };
    const refreshHistory = async () => {
      if (authBlocked || historyRequest) return;
      const requestToken = token;
      const controller = new AbortController();
      historyRequest = controller;
      const timeout = setTimeout(() => controller.abort(), 10000);
      try {
        const response = await fetch("/api/v1/history", { headers: headers(), cache: "no-store", signal: controller.signal });
        checkResponse(response, requestToken);
        const points = await response.json();
        if (requestToken !== token) return;
        historyPoints = points;
        historyError = "";
        renderHistory();
      } catch (error) {
        if (requestToken === token) {
          const reason = controller.signal.aborted ? "request timed out" : String(error);
          historyError = ` · Update failed: ${reason}. ${authBlocked ? "Check authentication and retry." : "Retrying automatically."}`;
          renderHistory();
        }
      } finally {
        clearTimeout(timeout);
        historyRequest = null;
        if (requestToken !== token) refreshHistory();
      }
    };
    for (const selector of ["#history-metric", "#history-range"]) {
      document.querySelector(selector).addEventListener("change", () => { selectedChartTimestamp = null; renderHistory(); });
    }
    const historyChart = document.querySelector("#history-chart");
    const selectChartPoint = event => {
      if (!chartPoints.length) return;
      const rect = historyChart.getBoundingClientRect();
      const x = (event.clientX - rect.left) * historyChart.width / rect.width;
      if (x < 80 || x > historyChart.width - 22) return;
      let nearest = 0;
      for (let i = 1; i < chartPoints.length; i++) {
        if (Math.abs(chartPoints[i].x - x) < Math.abs(chartPoints[nearest].x - x)) nearest = i;
      }
      selectedChartTimestamp = chartPoints[nearest].timestamp;
      renderHistory();
    };
    historyChart.addEventListener("pointermove", selectChartPoint);
    historyChart.addEventListener("pointerdown", selectChartPoint);
    historyChart.addEventListener("pointerleave", event => {
      if (event.pointerType !== "touch") { selectedChartTimestamp = null; renderHistory(); }
    });
    historyChart.addEventListener("keydown", event => {
      if (!chartPoints.length || !["ArrowLeft", "ArrowRight"].includes(event.key)) return;
      event.preventDefault();
      const direction = event.key === "ArrowRight" ? 1 : -1;
      const index = chartPoints.findIndex(point => point.timestamp === selectedChartTimestamp);
      const next = index < 0 ? (direction > 0 ? 0 : chartPoints.length - 1)
        : Math.max(0, Math.min(chartPoints.length - 1, index + direction));
      selectedChartTimestamp = chartPoints[next].timestamp;
      renderHistory();
    });
    setInterval(refreshHistory, 5000);
    const renderActivity = () => {
      const filter = document.querySelector("#activity-filter").value.toLowerCase();
      const list = document.querySelector("#activity-list");
      const entries = activityEvents.filter(entry => `${entry.category} ${entry.message}`.toLowerCase().includes(filter));
      const items = entries.map(entry => {
        const item = document.createElement("li");
        item.textContent = `${formatTimestamp(entry.timestamp)} [${entry.category}] ${entry.message}`;
        return item;
      });
      if (!items.length) {
        const item = document.createElement("li");
        item.textContent = filter ? "No matching activity." : "No activity yet.";
        items.push(item);
      }
      list.replaceChildren(...items);
    };
    const refreshActivity = async () => {
      if (authBlocked || activityRequest) return;
      const requestToken = token;
      const controller = new AbortController();
      activityRequest = controller;
      const timeout = setTimeout(() => controller.abort(), 10000);
      try {
        const response = await fetch("/api/v1/activity-events", { headers: headers(), cache: "no-store", signal: controller.signal });
        checkResponse(response, requestToken);
        const entries = await response.json();
        if (requestToken !== token) return;
        activityEvents = entries;
        activityUpdatedAt = new Date();
        renderActivity();
        document.querySelector("#activity-status").textContent = `Updated ${activityUpdatedAt.toLocaleTimeString()}`;
      } catch (error) {
        if (requestToken === token) {
          const reason = controller.signal.aborted ? "request timed out" : String(error);
          const retry = authBlocked ? "Check authentication and retry." : "Retrying automatically.";
          const previous = activityUpdatedAt ? ` Last successful update: ${activityUpdatedAt.toLocaleTimeString()}.` : "";
          document.querySelector("#activity-status").textContent = `Activity unavailable: ${reason}. ${retry}${previous}`;
        }
      } finally {
        clearTimeout(timeout);
        activityRequest = null;
        if (requestToken !== token) refreshActivity();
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

    const render = (snapshot, forcePeerUpdate = false) => {
      latestSnapshot = snapshot;
      const server = snapshot.server;
      document.querySelector("#local-dev-warning").hidden = !server.local_dev;
      document.querySelector("#authentication").hidden = !!server.local_dev;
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
        ["ENR fork mismatches", discovery.rejected_candidates == null ? UNKNOWN : discovery.rejected_candidates.toLocaleString("en-US"), "Discovery events with a fork hash different from the configured hash, since discovery last started. Not a unique peer count."],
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
      const pageCount = Math.max(1, Math.ceil(peers.length / 25));
      peerPage = Math.min(peerPage, pageCount - 1);
      document.querySelector("#peer-page").textContent = `Page ${peerPage + 1} of ${pageCount} · ${peers.length} matching`;
      document.querySelector("#peer-prev").disabled = peerPage === 0;
      document.querySelector("#peer-next").disabled = peerPage >= pageCount - 1;
      const visiblePeers = peers.slice(peerPage * 25, (peerPage + 1) * 25);
      const existingRows = [...container.querySelectorAll("tbody tr")];
      const values = peer => [
        peer.endpoint, peer.state, peer.client_id || UNKNOWN, peer.eth_version ? `eth/${peer.eth_version}` : UNKNOWN,
        peer.last_activity_seconds_ago == null ? UNKNOWN : `${peer.last_activity_seconds_ago}s ago`,
        peer.reconnect_attempts == null ? UNKNOWN : String(peer.reconnect_attempts),
        peer.messages_received.toLocaleString("en-US"), shortId(peer.node_id),
      ];
      if (!forcePeerUpdate && existingRows.length && existingRows.length === visiblePeers.length &&
          existingRows.every((row, index) => row.dataset.nodeId === visiblePeers[index].node_id && row.dataset.state === visiblePeers[index].state)) {
        existingRows.forEach((row, index) => {
          const peer = visiblePeers[index];
          values(peer).forEach((value, cellIndex) => {
            const cell = row.cells[cellIndex];
            if (cell.textContent !== value) cell.textContent = value;
            if (cellIndex === 2) {
              const tip = peer.client_id ? "Client software announced by the peer." : "No Hello received yet, so the client is unknown.";
              cell.dataset.tip = tip;
              cell.setAttribute("aria-label", `${value}: ${tip}`);
            }
          });
        });
        renderPeerTooltip();
        return;
      }
      if (!forcePeerUpdate && (container.matches(":hover") || container.contains(document.activeElement))) return;
      hoveredPeerTip = undefined;
      renderPeerTooltip();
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
      visiblePeers.forEach(peer => {
        const row = body.insertRow();
        row.dataset.nodeId = peer.node_id;
        row.dataset.state = peer.state;
        const peerValues = values(peer);
        const add = (text, className, tip) => {
          const cell = row.insertCell();
          cell.textContent = text;
          if (className) cell.className = className;
          if (tip) { cell.className = `${className || ""} tip`.trim(); cell.dataset.tip = tip; cell.tabIndex = 0; cell.setAttribute("aria-label", `${text}: ${tip}`); }
        };
        add(peerValues[0], "mono");
        add(peerValues[1]);
        add(peerValues[2], "", peer.client_id ? "Client software announced by the peer." : "No Hello received yet, so the client is unknown.");
        add(peerValues[3]);
        add(peerValues[4], "num");
        add(peerValues[5], "num");
        add(peerValues[6], "num");
        add(peerValues[7], "mono", peer.node_id);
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

    const peerTable = document.querySelector("#peer-table");
    const peerTooltip = document.querySelector("#peer-tooltip");
    let hoveredPeerTip;
    let focusedPeerTip;
    const renderPeerTooltip = () => {
      const tip = focusedPeerTip || hoveredPeerTip;
      if (!tip || !tip.isConnected) { peerTooltip.hidden = true; return; }
      const anchor = tip.getBoundingClientRect();
      const container = peerTable.getBoundingClientRect();
      if (anchor.right <= container.left || anchor.left >= container.right || anchor.bottom <= 0 || anchor.top >= innerHeight) {
        peerTooltip.hidden = true;
        return;
      }
      peerTooltip.textContent = tip.dataset.tip;
      peerTooltip.hidden = false;
      const box = peerTooltip.getBoundingClientRect();
      const left = Math.max(8, Math.min(anchor.left, innerWidth - box.width - 8));
      const below = anchor.bottom + 8;
      const top = below + box.height <= innerHeight - 8 ? below : Math.max(8, anchor.top - box.height - 8);
      peerTooltip.style.left = `${left}px`;
      peerTooltip.style.top = `${top}px`;
    };
    peerTable.addEventListener("pointerover", event => {
      hoveredPeerTip = event.target.closest(".tip");
      renderPeerTooltip();
    });
    peerTable.addEventListener("pointerout", event => {
      hoveredPeerTip = event.relatedTarget instanceof Element ? event.relatedTarget.closest(".tip") : null;
      if (hoveredPeerTip && !peerTable.contains(hoveredPeerTip)) hoveredPeerTip = null;
      renderPeerTooltip();
    });
    peerTable.addEventListener("pointerleave", () => {
      hoveredPeerTip = null;
      renderPeerTooltip();
      if (latestSnapshot && !peerTable.contains(document.activeElement)) render(latestSnapshot);
    });
    peerTable.addEventListener("focusin", event => {
      focusedPeerTip = event.target.closest(".tip");
      renderPeerTooltip();
      requestAnimationFrame(renderPeerTooltip);
    });
    peerTable.addEventListener("focusout", () => {
      queueMicrotask(() => {
        focusedPeerTip = document.activeElement.closest(".tip");
        if (focusedPeerTip && !peerTable.contains(focusedPeerTip)) focusedPeerTip = null;
        renderPeerTooltip();
        if (latestSnapshot && !peerTable.matches(":hover") && !peerTable.contains(document.activeElement)) render(latestSnapshot);
      });
    });
    peerTable.addEventListener("scroll", renderPeerTooltip);
    window.addEventListener("scroll", renderPeerTooltip);
    window.addEventListener("resize", renderPeerTooltip);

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
      if (input.value !== token) {
        activityEvents = [];
        activityUpdatedAt = undefined;
        historyPoints = [];
        historyError = "";
        selectedChartTimestamp = null;
        document.querySelector("#activity-list").replaceChildren();
        document.querySelector("#activity-status").textContent = "";
        renderHistory();
      }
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
    document.querySelector("#peer-filter").addEventListener("input", () => { peerPage = 0; if (latestSnapshot) render(latestSnapshot, true); });
    document.querySelector("#peer-sort").addEventListener("change", () => { peerPage = 0; if (latestSnapshot) render(latestSnapshot, true); });
    document.querySelector("#peer-prev").addEventListener("click", () => { peerPage--; if (latestSnapshot) render(latestSnapshot, true); });
    document.querySelector("#peer-next").addEventListener("click", () => { peerPage++; if (latestSnapshot) render(latestSnapshot, true); });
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
