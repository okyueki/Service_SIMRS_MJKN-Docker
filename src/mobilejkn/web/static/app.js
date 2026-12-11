(() => {
  "use strict";

  const state = {
    logs: [],
    lastLogSeq: 0,
    paused: false,
    isSyncing: false,
    isSatuSehatSyncing: false,
    activePage: "monitor",
    activeSsTab: "summary",
    activeTab: "checkin",
    queues: { checkin: [], cancel: [], onsite: [] },
    selectedRow: null,
    inspectedNoRawat: "",
    manualPlan: null,
    bpjsTasks: [],
    ssVisits: [],
    ssTraces: [],
    ssTracesLoadedOnce: false,
  };

  const esc = (v) =>
    String(v ?? "").replace(/[&<>"']/g, (ch) => ({
      "&": "&amp;",
      "<": "&lt;",
      ">": "&gt;",
      '"': "&quot;",
      "'": "&#39;",
    }[ch]));

  const todayIso = () => {
    const d = new Date();
    const pad = (n) => String(n).padStart(2, "0");
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
  };

  const fmtCountdown = (sec) => {
    if (!sec || sec <= 0) return "00:00";
    const s = Number(sec);
    const h = Math.floor(s / 3600);
    const m = Math.floor((s % 3600) / 60);
    const r = s % 60;
    const p = (n) => String(n).padStart(2, "0");
    return h > 0 ? `${p(h)}:${p(m)}:${p(r)}` : `${p(m)}:${p(r)}`;
  };

  const normLevel = (lvl) => {
    const k = String(lvl || "info").toLowerCase();
    if (k === "warning" || k === "warn") return "WARN";
    if (k === "success") return "SUCCESS";
    if (k === "error") return "ERROR";
    return "INFO";
  };

  async function api(url, opts = {}) {
    const res = await fetch(url, {
      headers: { "Content-Type": "application/json" },
      ...opts,
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      throw new Error(data.detail || `HTTP ${res.status}`);
    }
    return data;
  }

  // Navigation & Responsive Drawer
  const sidebarEl = document.getElementById("sidebar");
  const sidebarBackdrop = document.getElementById("sidebar-backdrop");
  const menuToggleBtn = document.getElementById("menu-toggle-btn");

  function setDrawerOpen(open) {
    if (!sidebarEl || !sidebarBackdrop || !menuToggleBtn) return;
    sidebarEl.classList.toggle("is-open", open);
    sidebarBackdrop.classList.toggle("hidden", !open);
    menuToggleBtn.setAttribute("aria-expanded", String(open));
  }

  if (menuToggleBtn && sidebarBackdrop) {
    menuToggleBtn.addEventListener("click", () => {
      setDrawerOpen(!sidebarEl.classList.contains("is-open"));
    });
    sidebarBackdrop.addEventListener("click", () => setDrawerOpen(false));
  }

  function refreshScrollTriggers() {
    if (typeof window.ScrollTrigger !== "undefined") {
      requestAnimationFrame(() => window.ScrollTrigger.refresh());
    }
  }

  function bindTabButtons(selector, onSelect) {
    document.querySelectorAll(selector).forEach((btn) => {
      btn.addEventListener("click", () => {
        document.querySelectorAll(selector).forEach((b) => {
          b.classList.remove("active");
          if (b.hasAttribute("aria-selected")) b.setAttribute("aria-selected", "false");
          if (b.hasAttribute("aria-current")) b.removeAttribute("aria-current");
        });
        btn.classList.add("active");
        if (btn.getAttribute("role") === "tab") btn.setAttribute("aria-selected", "true");
        if (btn.classList.contains("nav-btn")) btn.setAttribute("aria-current", "page");
        onSelect(btn);
      });
    });
  }

  bindTabButtons(".nav-btn", (btn) => {
    document.querySelectorAll(".page").forEach((p) => p.classList.remove("active"));
    const key = btn.dataset.page;
    state.activePage = key;
    document.getElementById(`page-${key}`).classList.add("active");
    const labelSpan = btn.querySelector("span:last-child");
    document.getElementById("page-title").textContent = (labelSpan ? labelSpan.textContent : btn.textContent).trim();
    setDrawerOpen(false);
    const scroller = document.getElementById("main-content");
    if (scroller) scroller.scrollTop = 0;
    if (key === "monitor") renderLogs();
    if (key === "data" && !state.queuesLoadedOnce) {
      loadQueues();
    }
    if (key === "aplicares" && !state.aplicaresLoadedOnce) {
      loadAplicaresRooms();
    }
    if (key === "satusehat") {
      if (!state.satusehatLoadedOnce) loadSatuSehatSummary();
      if (state.activeSsTab === "logs") renderSatuSehatLogs();
    }
    if (key === "diagnostics") {
      loadPublicConfig();
    }
    refreshScrollTriggers();
  });

  // Monitor controls
  const monTgl1 = document.getElementById("mon-tgl1");
  const monTgl2 = document.getElementById("mon-tgl2");
  const dataTgl1 = document.getElementById("data-tgl1");
  const dataTgl2 = document.getElementById("data-tgl2");
  const ssTgl1 = document.getElementById("ss-tgl1");
  const ssTgl2 = document.getElementById("ss-tgl2");
  const t0 = todayIso();
  monTgl1.value = t0;
  monTgl2.value = t0;
  dataTgl1.value = t0;
  dataTgl2.value = t0;
  if (ssTgl1) ssTgl1.value = t0;
  if (ssTgl2) ssTgl2.value = t0;

  async function pushDateRange() {
    if (!monTgl1.value || !monTgl2.value) return;
    await api("/api/sync/date-range", {
      method: "POST",
      body: JSON.stringify({ tanggal1: monTgl1.value, tanggal2: monTgl2.value }),
    }).catch(() => {});
  }

  monTgl1.addEventListener("change", pushDateRange);
  monTgl2.addEventListener("change", pushDateRange);
  document.getElementById("mon-today-btn").addEventListener("click", () => {
    const d = todayIso();
    monTgl1.value = d;
    monTgl2.value = d;
    pushDateRange();
  });

  document.getElementById("mon-run-btn").addEventListener("click", async () => {
    await api("/api/sync/trigger", { method: "POST" }).catch((e) => alert(e.message));
  });

  document.getElementById("mon-pause-btn").addEventListener("click", async () => {
    await api("/api/sync/pause", {
      method: "POST",
      body: JSON.stringify({ paused: !state.paused }),
    }).catch((e) => alert(e.message));
  });

  // Logs & filters
  const categorySelect = document.getElementById("log-category-filter");
  const levelSelect = document.getElementById("log-level-filter");
  const errorsOnlyBtn = document.getElementById("log-errors-only-btn");
  const logSearch = document.getElementById("log-search-input");
  const logViewer = document.getElementById("log-viewer");
  const logCountLabel = document.getElementById("log-count-label");
  const autoScrollChk = document.getElementById("log-autoscroll");

  function formatLogLine(entry) {
    const ts = String(entry.timestamp || "").replace("T", " ");
    return `[${ts}] [${normLevel(entry.level)}] ${entry.message}`;
  }

  function matchesCategory(entry) {
    const mode = categorySelect ? categorySelect.value : "bpjs";
    const cat = String(entry.category || "").toLowerCase();
    if (mode === "ALL") return true;
    if (mode === "bpjs") return cat !== "satusehat";
    if (mode === "mjkn") return cat !== "satusehat" && cat !== "aplicares";
    return cat === mode;
  }

  function matchesLog(entry) {
    if (!matchesCategory(entry)) return false;
    const target = levelSelect.value;
    if (target !== "ALL" && normLevel(entry.level) !== target) return false;
    const q = logSearch.value.trim().toLowerCase();
    if (q && !formatLogLine(entry).toLowerCase().includes(q)) return false;
    return true;
  }

  function appendLogDom(container, entries) {
    const frag = document.createDocumentFragment();
    for (const entry of entries) {
      const div = document.createElement("div");
      const lvl = normLevel(entry.level).toLowerCase();
      div.className = `log-line ${lvl}`;
      div.textContent = formatLogLine(entry);
      frag.appendChild(div);
    }
    container.replaceChildren(frag);
  }

  function renderLogs() {
    if (state.activePage === "monitor") {
      const categoryLogs = state.logs.filter(matchesCategory);
      const filtered = categoryLogs.filter((entry) => {
        const target = levelSelect.value;
        if (target !== "ALL" && normLevel(entry.level) !== target) return false;
        const q = logSearch.value.trim().toLowerCase();
        if (q && !formatLogLine(entry).toLowerCase().includes(q)) return false;
        return true;
      });
      appendLogDom(logViewer, filtered);
      logCountLabel.textContent =
        filtered.length === categoryLogs.length
          ? `${categoryLogs.length} log`
          : `${filtered.length} dari ${categoryLogs.length} log`;
      if (autoScrollChk.checked) {
        logViewer.scrollTop = logViewer.scrollHeight;
      }
    }
    renderSatuSehatLogs();
  }

  if (categorySelect) {
    categorySelect.addEventListener("change", renderLogs);
  }
  levelSelect.addEventListener("change", () => {
    errorsOnlyBtn.classList.toggle("active", levelSelect.value === "ERROR");
    renderLogs();
  });
  errorsOnlyBtn.addEventListener("click", () => {
    levelSelect.value = levelSelect.value === "ERROR" ? "ALL" : "ERROR";
    errorsOnlyBtn.classList.toggle("active", levelSelect.value === "ERROR");
    renderLogs();
  });
  logSearch.addEventListener("input", renderLogs);

  document.querySelectorAll(".metric-card").forEach((card) => {
    card.addEventListener("click", () => {
      levelSelect.value = card.dataset.level || "ALL";
      errorsOnlyBtn.classList.toggle("active", levelSelect.value === "ERROR");
      renderLogs();
    });
  });

  document.getElementById("log-clear-btn").addEventListener("click", async () => {
    await api("/api/logs", { method: "DELETE" });
    state.logs = [];
    renderLogs();
  });

  document.getElementById("log-export-btn").addEventListener("click", () => {
    const lines = state.logs.filter(matchesLog).map(formatLogLine).join("\n");
    const blob = new Blob([lines ? lines + "\n" : ""], { type: "text/plain;charset=utf-8" });
    const a = document.createElement("a");
    a.href = URL.createObjectURL(blob);
    a.download = `mobilejkn-log-${todayIso()}.txt`;
    a.click();
    URL.revokeObjectURL(a.href);
  });

  function applySnapshot(snap) {
    if (!snap) return;
    const prevSsSyncing = state.isSatuSehatSyncing;
    state.paused = Boolean(snap.paused);
    state.isSyncing = Boolean(snap.is_syncing);
    state.isSatuSehatSyncing = Boolean(snap.is_satusehat_syncing);

    const ssFastBtn = document.getElementById("ss-fast-btn");
    const ssFullBtn = document.getElementById("ss-sync-btn");
    if (ssFastBtn) ssFastBtn.disabled = state.isSatuSehatSyncing;
    if (ssFullBtn) ssFullBtn.disabled = state.isSatuSehatSyncing;

    const ssWorkerPill = document.getElementById("ss-worker-pill");
    if (ssWorkerPill) {
      if (state.isSatuSehatSyncing) {
        ssWorkerPill.textContent = "Sedang Mengirim...";
        ssWorkerPill.className = "pill pill-warn mono";
      } else if (snap.satusehat_active) {
        ssWorkerPill.textContent = `Batch: ${fmtCountdown(snap.satusehat_countdown_seconds)}`;
        ssWorkerPill.className = "pill pill-ok mono";
      } else {
        ssWorkerPill.textContent = "Batch: Nonaktif";
        ssWorkerPill.className = "pill pill-neutral mono";
      }
    }
    if (prevSsSyncing && !state.isSatuSehatSyncing && state.satusehatLoadedOnce) {
      loadSatuSehatSummary();
      if (state.ssVisitsLoadedOnce) loadSatuSehatVisits();
      if (state.ssTracesLoadedOnce) loadSatuSehatTraces();
    }

    const envPill = document.getElementById("pill-env");
    envPill.textContent = snap.environment || "DEV";
    envPill.className = `pill ${snap.environment === "PROD" ? "pill-ok" : "pill-warn"}`;

    const dbPill = document.getElementById("pill-db");
    if (snap.db_connected === true) {
      dbPill.textContent = "DB: Terhubung";
      dbPill.className = "pill pill-ok";
    } else if (snap.db_connected === false) {
      dbPill.textContent = "DB: Terputus";
      dbPill.className = "pill pill-err";
    } else {
      dbPill.textContent = "DB: Belum Dicek";
      dbPill.className = "pill pill-neutral";
    }
    dbPill.title = snap.db_message || "";

    document.getElementById("pill-worker").textContent = `Worker: ${snap.status}`;
    document.getElementById("pill-countdown").textContent =
      `Siklus Berikutnya: ${fmtCountdown(snap.countdown_seconds)}`;

    document.getElementById("mon-run-btn").disabled = state.isSyncing;
    document.getElementById("mon-pause-btn").textContent = state.paused ? "Resume" : "Pause";

    if (snap.tanggal1 && document.activeElement !== monTgl1) monTgl1.value = snap.tanggal1;
    if (snap.tanggal2 && document.activeElement !== monTgl2) monTgl2.value = snap.tanggal2;

    const sum = snap.last_summary;
    const banner = document.getElementById("cycle-banner");
    const failedCard = document.getElementById("card-failed");
    if (sum) {
      document.getElementById("metric-processed").textContent = sum.total_processed;
      document.getElementById("metric-succeeded").textContent = sum.succeeded;
      document.getElementById("metric-failed").textContent = sum.failed;
      document.getElementById("metric-cancelled").textContent = sum.cancelled;
      failedCard.classList.toggle("has-error", sum.failed > 0);
      const ts = (snap.last_cycle_at || "").split("T")[1] || "";
      if (sum.failed > 0) {
        banner.className = "card banner error";
        banner.textContent = `Siklus terakhir ${ts} — Ditemukan ${sum.failed} kendala (${sum.succeeded} sukses, ${sum.total_processed} diperiksa). Klik kartu 'Gagal' untuk filter error.`;
      } else if (sum.total_processed === 0) {
        banner.className = "card banner ok";
        banner.textContent = `Siklus terakhir ${ts} — Tidak ada antrean baru yang perlu dikirim.`;
      } else {
        banner.className = "card banner ok";
        banner.textContent = `Siklus terakhir ${ts} — Semua proses lancar (${sum.total_processed} diperiksa, ${sum.succeeded} sukses, ${sum.cancelled} batal).`;
      }
    }
  }

  function startSSE() {
    const es = new EventSource("/api/events");
    const handlePayload = (ev) => {
      try {
        const payload = JSON.parse(ev.data);
        if (payload.snapshot) applySnapshot(payload.snapshot);
        if (Array.isArray(payload.logs) && payload.logs.length > 0) {
          for (const item of payload.logs) {
            if (item.seq > state.lastLogSeq) {
              state.logs.push(item);
              state.lastLogSeq = item.seq;
            }
          }
          if (state.logs.length > 2000) {
            const ssOnly = state.logs.filter((e) => String(e.category || "").toLowerCase() === "satusehat").slice(-2000);
            const otherOnly = state.logs.filter((e) => String(e.category || "").toLowerCase() !== "satusehat").slice(-2000);
            state.logs = [...otherOnly, ...ssOnly].sort((a, b) => a.seq - b.seq);
          }
          renderLogs();
        }
      } catch (_err) {}
    };
    es.addEventListener("snapshot", handlePayload);
    es.addEventListener("update", handlePayload);
  }

  // Data Antrean
  const COLUMNS = {
    checkin: [
      ["nobooking", "No. Booking"], ["no_rawat", "No. Rawat"], ["no_rkm_medis", "No. RM"],
      ["nm_pasien", "Nama Pasien"], ["tanggalperiksa", "Tgl Periksa"], ["nm_poli", "Poliklinik"],
      ["nm_dokter", "Dokter"], ["status", "Status"], ["stts", "Status RS"],
      ["jejak_layanan", "Jejak Layanan"], ["kroscek_status", "Kroscek"], ["validasi", "Validasi"],
      ["task_1", "T1"], ["task_2", "T2"], ["task_3", "T3"], ["task_4", "T4"],
      ["task_5", "T5"], ["task_6", "T6"], ["task_7", "T7"], ["task_99", "T99"],
      ["sync_note", "Catatan Sync"],
    ],
    cancel: [
      ["nobooking", "No. Booking"], ["no_rawat_batal", "No. Rawat Batal"], ["nomorreferensi", "No. Referensi"],
      ["tanggalbatal", "Tgl Batal"], ["keterangan", "Keterangan"], ["statuskirim", "Status Kirim"],
    ],
    onsite: [
      ["no_reg", "No. Reg"], ["no_rawat", "No. Rawat"], ["tgl_registrasi", "Tgl Reg"],
      ["jam_reg", "Jam Reg"], ["no_rkm_medis", "No. RM"], ["nm_pasien", "Nama Pasien"],
      ["nm_poli", "Poliklinik"], ["nm_dokter", "Dokter"], ["stts_daftar", "Status Daftar"],
      ["kd_pj", "Cara Bayar"], ["stts", "Status RS"], ["jejak_layanan", "Jejak Layanan"],
      ["kroscek_status", "Kroscek"],
      ["task_1", "T1"], ["task_2", "T2"], ["task_3", "T3"], ["task_4", "T4"],
      ["task_5", "T5"], ["task_6", "T6"], ["task_7", "T7"], ["task_99", "T99"],
      ["sync_note", "Catatan Sync"],
    ],
  };

  function badgeClassFor(key, val) {
    const v = String(val || "").trim();
    if (key === "task_99") return v === "Sudah" ? "badge badge-err" : "badge badge-muted";
    if (key.startsWith("task_")) return v === "Sudah" ? "badge badge-ok" : "badge badge-muted";
    if (key === "stts" || key === "statuskirim") {
      if (v === "Sudah") return "badge badge-ok";
      if (v === "Belum") return "badge badge-warn";
      if (v === "Batal") return "badge badge-err";
    }
    if (key === "status") {
      if (v === "Checkin") return "badge badge-info";
      if (v === "Batal") return "badge badge-err";
    }
    if (key === "kroscek_status") {
      if (v === "Terlayani (Lengkap)") return "badge badge-ok";
      if (v === "Terlayani (Farmasi Belum)") return "badge badge-info";
      if (v === "Terlayani (Task Macet)" || v === "Batal RS (Belum T99)") return "badge badge-err";
      if (v === "Belum Dilayani (Potensi Batal)" || v.includes("Tanpa Jejak")) return "badge badge-warn";
      return "badge badge-muted";
    }
    return "";
  }

  function filterQueueRows(rows, tab) {
    const q = document.getElementById("data-search-input").value.trim().toLowerCase();
    const poli = document.getElementById("data-poli-filter").value;
    const dokter = document.getElementById("data-dokter-filter").value;
    const st = document.getElementById("data-status-filter").value;
    return rows.filter((r) => {
      if (q) {
        const hay = Object.values(r).filter((v) => v != null).join(" ").toLowerCase();
        if (!hay.includes(q)) return false;
      }
      if (tab !== "cancel") {
        if (poli && String(r.nm_poli || "").trim() !== poli) return false;
        if (dokter && String(r.nm_dokter || "").trim() !== dokter) return false;
      }
      if (st === "ALL") return true;
      if (tab === "cancel") {
        return st === "BATAL" ? String(r.statuskirim || "").trim() === "Belum" : true;
      }
      if (st === "INCOMPLETE") return ["1","2","3","4","5"].some((t) => r[`task_${t}`] !== "Sudah") && r.task_99 !== "Sudah";
      if (st === "POLI_DONE") return r.task_5 === "Sudah";
      if (st === "FARMASI") return r.task_6 === "Sudah" || r.task_7 === "Sudah";
      if (st === "BATAL") return r.task_99 === "Sudah" || String(r.status || "").trim() === "Batal";
      return r.kroscek_status === st;
    });
  }

  function fillSelect(sel, items, allLabel) {
    const prev = sel.value;
    sel.innerHTML = `<option value="">${esc(allLabel)}</option>` + items.map((v) => `<option value="${esc(v)}">${esc(v)}</option>`).join("");
    if (items.includes(prev)) sel.value = prev;
  }

  function populateDropdowns() {
    const all = [...state.queues.checkin, ...state.queues.onsite];
    const polis = [...new Set(all.map((r) => String(r.nm_poli || "").trim()).filter(Boolean))].sort();
    fillSelect(document.getElementById("data-poli-filter"), polis, "Semua Poli");
    refreshDokterOptions();
  }

  function refreshDokterOptions() {
    const poli = document.getElementById("data-poli-filter").value;
    const all = [...state.queues.checkin, ...state.queues.onsite];
    const doks = [
      ...new Set(
        all
          .filter((r) => !poli || String(r.nm_poli || "").trim() === poli)
          .map((r) => String(r.nm_dokter || "").trim())
          .filter(Boolean)
      ),
    ].sort();
    fillSelect(document.getElementById("data-dokter-filter"), doks, "Semua Dokter");
  }

  function renderQueueTable() {
    if (!COLUMNS[state.activeTab]) {
      state.activeTab = "checkin";
    }
    const cols = COLUMNS[state.activeTab];
    const thead = document.getElementById("queue-thead");
    const tbody = document.getElementById("queue-tbody");

    const fCheckin = filterQueueRows(state.queues.checkin, "checkin");
    const fCancel = filterQueueRows(state.queues.cancel, "cancel");
    const fOnsite = filterQueueRows(state.queues.onsite, "onsite");

    const setTabLabel = (id, name, vis, tot) => {
      document.getElementById(id).textContent =
        tot === 0 ? `${name} (0)` : vis !== tot ? `${name} (${vis}/${tot})` : `${name} (${tot})`;
    };
    setTabLabel("tab-btn-checkin", "Mobile JKN Check-in", fCheckin.length, state.queues.checkin.length);
    setTabLabel("tab-btn-cancel", "Antrean Batal", fCancel.length, state.queues.cancel.length);
    setTabLabel("tab-btn-onsite", "Onsite / Non-JKN", fOnsite.length, state.queues.onsite.length);

    thead.innerHTML = `<tr>${cols.map(([, label]) => `<th>${esc(label)}</th>`).join("")}</tr>`;
    const activeRows = state.activeTab === "checkin" ? fCheckin : state.activeTab === "cancel" ? fCancel : fOnsite;

    const frag = document.createDocumentFragment();
    for (const row of activeRows) {
      const tr = document.createElement("tr");
      const nr = String(row.no_rawat || row.no_rawat_batal || "").trim();
      if (state.selectedRow && (state.selectedRow.no_rawat || state.selectedRow.no_rawat_batal) === nr && nr) {
        tr.classList.add("selected");
      }
      for (const [key] of cols) {
        const td = document.createElement("td");
        const val = row[key] ?? "";
        const cls = badgeClassFor(key, val);
        if (cls) {
          const span = document.createElement("span");
          span.className = cls;
          span.textContent = String(val);
          td.appendChild(span);
        } else {
          td.textContent = String(val);
        }
        tr.appendChild(td);
      }
      tr.addEventListener("click", () => {
        tbody.querySelectorAll("tr").forEach((el) => el.classList.remove("selected"));
        tr.classList.add("selected");
        state.selectedRow = row;
      });
      tr.addEventListener("dblclick", () => {
        state.selectedRow = row;
        inspectSelectedRow();
      });
      frag.appendChild(tr);
    }
    tbody.replaceChildren(frag);
  }

  async function loadQueues() {
    const btn = document.getElementById("data-load-btn");
    const status = document.getElementById("data-status-label");
    btn.disabled = true;
    status.className = "hint";
    status.textContent = "Memuat data dari database...";
    try {
      const data = await api(
        `/api/queues?tanggal1=${encodeURIComponent(dataTgl1.value)}&tanggal2=${encodeURIComponent(dataTgl2.value)}`
      );
      state.queues = { checkin: data.checkin, cancel: data.cancel, onsite: data.onsite };
      state.queuesLoadedOnce = true;
      populateDropdowns();
      renderQueueTable();
      refreshScrollTriggers();
      status.className = "hint ok";
      status.textContent = `Data dimuat: ${data.counts.checkin} Check-in, ${data.counts.cancel} Batal, ${data.counts.onsite} Onsite`;
    } catch (err) {
      status.className = "hint error";
      status.textContent = `Gagal memuat data: ${err.message}`;
    } finally {
      btn.disabled = false;
    }
  }

  async function inspectSelectedRow() {
    const status = document.getElementById("data-status-label");
    const row = state.selectedRow;
    const nr = String(row?.no_rawat || row?.no_rawat_batal || "").trim();
    if (!nr) {
      status.className = "hint error";
      status.textContent = "Pilih baris pasien yang memiliki No. Rawat terlebih dahulu.";
      return;
    }
    await inspectNoRawat(nr);
  }

  async function inspectNoRawat(noRawat) {
    const status = document.getElementById("data-status-label");
    status.className = "hint";
    status.textContent = `Mendeteksi layanan untuk ${noRawat}...`;
    try {
      const rep = await api(`/api/timeline?no_rawat=${encodeURIComponent(noRawat)}`);
      state.inspectedNoRawat = rep.no_rawat;
      const services = rep.detected_services.length ? rep.detected_services.join(" • ") : "Belum ada aktivitas klinis";
      const sent = Object.keys(rep.sent_tasks).map((t) => `T${t}`).join(", ") || "-";
      const recs = ["4", "5", "6", "7"].map((t) => {
        const v = rep.recommended_times[t];
        return `T${t}=${v ? v.slice(11, 19) : "-"}`;
      }).join(" | ");
      document.getElementById("inspector-summary").innerHTML =
        `<b>No. Rawat:</b> ${esc(rep.no_rawat)} &nbsp;|&nbsp; <b>Layanan:</b> ${esc(services)} &nbsp;|&nbsp; <b>Task Terkirim:</b> ${esc(sent)}<br><b>Kandidat Task:</b> ${esc(recs)}`;

      const tbody = document.getElementById("timeline-tbody");
      tbody.innerHTML = rep.events.map((ev) =>
        `<tr><td>${esc(ev.waktu)}</td><td>${esc(ev.layanan)}</td><td>${esc(ev.sumber)}</td><td>${esc(ev.detail)}</td><td>${esc(ev.task_hint)}</td></tr>`
      ).join("");

      const notes = [...rep.warnings];
      if (rep.sync_note) notes.push(`Kendala Sync Terakhir: ${rep.sync_note}`);
      const warnEl = document.getElementById("inspector-warnings");
      if (notes.length) {
        warnEl.textContent = "Catatan: " + notes.join(" | ");
        warnEl.className = (rep.sync_note || notes.some((n) => n.includes("Anomali"))) ? "hint error" : "hint";
      } else {
        warnEl.textContent = "Catatan: Kronologi layanan normal, tidak ada anomali.";
        warnEl.className = "hint ok";
      }
      document.getElementById("inspector-card").classList.remove("hidden");
      refreshScrollTriggers();
      document.getElementById("inspector-card").scrollIntoView({ behavior: "smooth", block: "nearest" });
      status.className = "hint ok";
      status.textContent = `Deteksi layanan selesai untuk ${rep.no_rawat} (${rep.events.length} jejak waktu).`;
    } catch (err) {
      status.className = "hint error";
      status.textContent = `Gagal deteksi layanan: ${err.message}`;
    }
  }

  document.getElementById("data-today-btn").addEventListener("click", () => {
    const d = todayIso();
    dataTgl1.value = d;
    dataTgl2.value = d;
  });
  document.getElementById("data-load-btn").addEventListener("click", loadQueues);
  document.getElementById("data-inspect-btn").addEventListener("click", inspectSelectedRow);
  document.getElementById("btn-close-inspector").addEventListener("click", () => {
    document.getElementById("inspector-card").classList.add("hidden");
    refreshScrollTriggers();
  });
  document.getElementById("data-search-input").addEventListener("input", renderQueueTable);
  document.getElementById("data-poli-filter").addEventListener("change", () => {
    refreshDokterOptions();
    renderQueueTable();
  });
  document.getElementById("data-dokter-filter").addEventListener("change", renderQueueTable);
  document.getElementById("data-status-filter").addEventListener("change", renderQueueTable);
  document.getElementById("data-reset-filter-btn").addEventListener("click", () => {
    document.getElementById("data-search-input").value = "";
    document.getElementById("data-poli-filter").value = "";
    refreshDokterOptions();
    document.getElementById("data-status-filter").value = "ALL";
    renderQueueTable();
  });
  bindTabButtons("#page-data .tab-btn", (btn) => {
    if (!btn.dataset.tab || !COLUMNS[btn.dataset.tab]) return;
    state.activeTab = btn.dataset.tab;
    renderQueueTable();
    refreshScrollTriggers();
  });

  // Manual Task Modal
  const modal = document.getElementById("manual-modal");
  const closeModal = () => modal.classList.add("hidden");
  document.getElementById("manual-close-top").addEventListener("click", closeModal);
  document.getElementById("manual-close-btn").addEventListener("click", closeModal);

  const toInputDt = (isoStr) => (isoStr ? isoStr.slice(0, 19) : "");
  const fromInputDt = (val) => (val && val.length === 16 ? `${val}:00` : val);

  function renderManualTable() {
    const plan = state.manualPlan;
    if (!plan) return;
    const bpjsMap = {};
    for (const item of state.bpjsTasks) {
      const tid = String(item.taskid || "").trim();
      if (tid) bpjsMap[tid] = item.wakturs || item.waktu || "Sudah";
    }
    const tbody = document.getElementById("manual-tbody");
    tbody.innerHTML = "";
    const fallbackDt = new Date(Date.now() - new Date().getTimezoneOffset() * 60000).toISOString().slice(0, 19);

    for (const step of plan.steps) {
      const locked = Boolean(step.sent_local) || Boolean(bpjsMap[step.task_id]);
      const tr = document.createElement("tr");
      const dtVal = toInputDt(step.sent_local || step.suggested_time || fallbackDt);
      const bpjsText = bpjsMap[step.task_id]
        ? `Sudah (${bpjsMap[step.task_id]})`
        : state.bpjsChecked ? "Belum" : "-";
      const tidEsc = esc(step.task_id);
      tr.innerHTML = `
        <td><input type="checkbox" data-tid="${tidEsc}" ${locked ? "disabled" : step.selected_default ? "checked" : ""}></td>
        <td><b>T${tidEsc}</b></td>
        <td>${esc(step.label)}</td>
        <td>${step.sent_local ? `Sudah (${esc(step.sent_local.slice(11, 19))})` : "Belum"}</td>
        <td>${esc(bpjsText)}</td>
        <td><input type="datetime-local" step="1" data-dt-tid="${tidEsc}" value="${esc(dtVal)}" ${locked || !step.selected_default ? "disabled" : ""}></td>
        <td data-res-tid="${tidEsc}">-</td>
      `;
      const chk = tr.querySelector(`input[data-tid="${step.task_id}"]`);
      const dtInput = tr.querySelector(`input[data-dt-tid="${step.task_id}"]`);
      chk.addEventListener("change", () => {
        dtInput.disabled = locked || !chk.checked;
      });
      tbody.appendChild(tr);
    }
    const localSent = new Set(plan.steps.filter((s) => s.sent_local).map((s) => s.task_id));
    const hasMissingLocal = state.bpjsTasks.some((t) => {
      const tid = String(t.taskid || "").trim();
      return tid && !localSent.has(tid);
    });
    document.getElementById("manual-sync-local-btn").disabled = !hasMissingLocal;
  }

  async function openManualModal(autoCheckBpjs) {
    if (!state.inspectedNoRawat) return;
    state.bpjsTasks = [];
    state.bpjsChecked = false;
    document.getElementById("manual-title").textContent = `Kirim Manual & Cek BPJS — ${state.inspectedNoRawat}`;
    document.getElementById("manual-action-status").textContent = "Memuat kandidat Task ID...";
    document.getElementById("manual-action-status").className = "hint";
    document.getElementById("manual-bpjs-status").textContent = "Belum cek ke server BPJS.";
    modal.classList.remove("hidden");
    try {
      const plan = await api(`/api/manual/plan?no_rawat=${encodeURIComponent(state.inspectedNoRawat)}`);
      state.manualPlan = plan;
      const jenis = plan.is_checkin ? "Mobile JKN Check-in" : "Onsite / Non-JKN";
      const addNote = plan.needs_add_antrean ? " | Perlu /antrean/add Non-JKN" : "";
      document.getElementById("manual-info").innerHTML =
        `<b>No. Rawat:</b> ${esc(plan.no_rawat)} &nbsp;|&nbsp; <b>Kode Booking:</b> ${esc(plan.kodebooking)} &nbsp;|&nbsp; <b>Pasien:</b> ${esc(plan.nm_pasien)} &nbsp;|&nbsp; <b>Status RS:</b> ${esc(plan.stts)} (${esc(jenis + addNote)})`;
      const warn = document.getElementById("manual-warnings");
      if (plan.warnings.length) {
        warn.textContent = "Peringatan: " + plan.warnings.join(" | ");
        warn.className = "hint error";
      } else {
        warn.textContent = "Kronologi siap diperiksa atau dikirim.";
        warn.className = "hint ok";
      }
      renderManualTable();
      document.getElementById("manual-action-status").textContent = "Siap. Periksa waktu lalu kirim atau cek ke server BPJS.";
      document.getElementById("manual-action-status").className = "hint ok";
      if (autoCheckBpjs) await runBpjsCheck(false);
    } catch (err) {
      document.getElementById("manual-action-status").textContent = `Gagal memuat plan: ${err.message}`;
      document.getElementById("manual-action-status").className = "hint error";
    }
  }

  async function runBpjsCheck(syncToLocal) {
    if (!state.manualPlan) return;
    const bpjsStatus = document.getElementById("manual-bpjs-status");
    const actStatus = document.getElementById("manual-action-status");
    bpjsStatus.textContent = syncToLocal ? "Menyinkronkan task BPJS ke lokal..." : "Mengecek task di server BPJS...";
    try {
      const res = await api("/api/manual/bpjs-tasks", {
        method: "POST",
        body: JSON.stringify({
          no_rawat: state.manualPlan.no_rawat,
          kodebooking: state.manualPlan.kodebooking,
          sync_to_local: syncToLocal,
        }),
      });
      if (!res.ok) {
        bpjsStatus.textContent = `BPJS (${res.code}): ${res.message}`;
        actStatus.textContent = `Cek task BPJS ditolak (${res.code}): ${res.message}`;
        actStatus.className = "hint error";
        return;
      }
      state.bpjsTasks = res.tasks || [];
      state.bpjsChecked = true;
      const tids = state.bpjsTasks.map((t) => `T${t.taskid}`).join(", ") || "kosong";
      if (res.inserted > 0) {
        bpjsStatus.textContent = `BPJS: ${tids} (${res.inserted} task disinkronkan ke lokal)`;
        await openManualModal(false);
        await inspectNoRawat(state.manualPlan.no_rawat);
        if (state.queuesLoadedOnce) await loadQueues();
        return;
      }
      bpjsStatus.textContent = `Server BPJS mencatat: ${tids}`;
      actStatus.textContent = `Cek BPJS selesai (${state.bpjsTasks.length} task ditemukan).`;
      actStatus.className = "hint ok";
      renderManualTable();
    } catch (err) {
      bpjsStatus.textContent = "Gagal cek server BPJS";
      actStatus.textContent = `Error: ${err.message}`;
      actStatus.className = "hint error";
    }
  }

  document.getElementById("btn-open-check-bpjs").addEventListener("click", () => openManualModal(true));
  document.getElementById("btn-open-manual-send").addEventListener("click", () => openManualModal(false));
  document.getElementById("manual-check-bpjs-btn").addEventListener("click", () => runBpjsCheck(false));
  document.getElementById("manual-sync-local-btn").addEventListener("click", () => runBpjsCheck(true));

  document.getElementById("manual-normalize-btn").addEventListener("click", () => {
    if (!state.manualPlan) return;
    let prevMs = null;
    for (const step of state.manualPlan.steps) {
      const tid = step.task_id;
      if (step.sent_local) {
        prevMs = Date.parse(step.sent_local);
        continue;
      }
      const chk = document.querySelector(`input[data-tid="${tid}"]`);
      const dtInput = document.querySelector(`input[data-dt-tid="${tid}"]`);
      const raw = chk && chk.checked ? fromInputDt(dtInput.value) : step.suggested_time;
      if (!raw) continue;
      let curMs = Date.parse(raw);
      if (Number.isNaN(curMs)) continue;
      if (prevMs !== null && curMs <= prevMs) {
        curMs = prevMs + 60000;
        const d = new Date(curMs - new Date().getTimezoneOffset() * 60000);
        if (dtInput) dtInput.value = d.toISOString().slice(0, 19);
      }
      prevMs = curMs;
    }
    const act = document.getElementById("manual-action-status");
    act.textContent = "Urutan waktu Task ID dirapikan secara berurutan (+1 menit).";
    act.className = "hint ok";
  });

  document.getElementById("manual-send-btn").addEventListener("click", async () => {
    if (!state.manualPlan) return;
    const tasks = [];
    for (const step of state.manualPlan.steps) {
      const chk = document.querySelector(`input[data-tid="${step.task_id}"]`);
      const dtInput = document.querySelector(`input[data-dt-tid="${step.task_id}"]`);
      if (chk && chk.checked && dtInput && dtInput.value) {
        tasks.push({ task_id: step.task_id, waktu: fromInputDt(dtInput.value) });
      }
    }
    const act = document.getElementById("manual-action-status");
    if (!tasks.length) {
      act.textContent = "Pilih minimal satu Task ID untuk dikirim.";
      act.className = "hint error";
      return;
    }
    act.textContent = "Mengirim Task ID terpilih ke BPJS...";
    act.className = "hint";
    try {
      const res = await api("/api/manual/send", {
        method: "POST",
        body: JSON.stringify({ no_rawat: state.manualPlan.no_rawat, tasks }),
      });
      for (const item of res.results || []) {
        const cell = document.querySelector(`td[data-res-tid="${item.task_id}"]`);
        if (cell) {
          cell.textContent = item.ok ? `Sukses (${item.code})` : `Gagal (${item.code}): ${item.message}`;
        }
      }
      act.textContent = res.ok ? "Pengiriman manual selesai sukses." : "Sebagian langkah gagal, cek kolom Hasil Kirim.";
      act.className = res.ok ? "hint ok" : "hint error";
      await inspectNoRawat(state.manualPlan.no_rawat);
      if (state.queuesLoadedOnce) await loadQueues();
    } catch (err) {
      act.textContent = `Gagal kirim: ${err.message}`;
      act.className = "hint error";
    }
  });

  // Diagnostics & Config
  async function loadPublicConfig() {
    try {
      const cfg = await api("/api/config");
      const fill = (id, entries) => {
        document.getElementById(id).innerHTML = entries
          .map(([k, v]) => `<dt>${esc(k)}</dt><dd>${esc(v)}</dd>`).join("");
      };
      fill("cfg-db-list", [
        ["Host", cfg.database.host],
        ["Port", cfg.database.port],
        ["Database", cfg.database.database],
        ["User", cfg.database.user],
        ["Password", cfg.database.has_password ? "Tersedia (tersembunyi)" : "Kosong"],
        ["Timeout", `${cfg.database.connect_timeout} detik`],
      ]);
      fill("cfg-bpjs-list", [
        ["Environment", cfg.bpjs.environment],
        ["Base URL", cfg.bpjs.base_url],
        ["Cons ID", cfg.bpjs.has_cons_id ? "Tersedia" : "Kosong"],
        ["Secret Key", cfg.bpjs.has_secret_key ? "Tersedia (tersembunyi)" : "Kosong"],
        ["User Key", cfg.bpjs.has_user_key ? "Tersedia (tersembunyi)" : "Kosong"],
        ["Verify SSL", cfg.bpjs.verify_ssl ? "Ya" : "Tidak"],
        ["HTTP Timeout", `${cfg.bpjs.timeout_seconds} detik`],
      ]);
      if (cfg.aplicares) {
        fill("cfg-aplicares-list", [
          ["Auto-Sync", cfg.aplicares.enabled ? "Aktif" : "Nonaktif"],
          ["Environment", cfg.aplicares.environment],
          ["Base URL", cfg.aplicares.base_url],
          ["Kode PPK", cfg.aplicares.kode_ppk || "Auto (setting.kode_ppk)"],
          ["Cons ID", cfg.aplicares.has_cons_id ? "Tersedia (tersembunyi)" : "Kosong"],
          ["Secret Key", cfg.aplicares.has_secret_key ? "Tersedia (tersembunyi)" : "Kosong"],
          ["User Key", cfg.aplicares.has_user_key ? "Tersedia (tersembunyi)" : "Kosong"],
          ["Interval Sync", `${cfg.aplicares.sync_interval_minutes} menit`],
          ["Mode Tersedia", cfg.aplicares.availability_mode],
          ["Verify SSL", cfg.aplicares.verify_ssl ? "Ya" : "Tidak"],
        ]);
      }
      if (cfg.satusehat) {
        fill("cfg-satusehat-list", [
          ["Auto-Sync", cfg.satusehat.enabled ? "Aktif (Worker Terpisah)" : "Nonaktif"],
          ["Environment", cfg.satusehat.environment],
          ["Auth URL", cfg.satusehat.auth_url],
          ["FHIR URL", cfg.satusehat.fhir_url],
          ["Organization ID", cfg.satusehat.has_organization_id ? "Tersedia (tersembunyi)" : "Kosong"],
          ["Client ID", cfg.satusehat.has_client_id ? "Tersedia (tersembunyi)" : "Kosong"],
          ["Client Secret", cfg.satusehat.has_client_secret ? "Tersedia (tersembunyi)" : "Kosong"],
          ["Fast / Batch", `${cfg.satusehat.fast_interval_minutes} mnt / ${cfg.satusehat.batch_interval_minutes} mnt (Startup: ${cfg.satusehat.run_on_startup ? "Ya" : "Tidak"})`],
          ["Worker Pool", `${cfg.satusehat.max_workers} thread`],
          ["Rate Limit", cfg.satusehat.max_requests_per_second > 0 ? `${cfg.satusehat.max_requests_per_second} req/detik` : "Tanpa batas"],
          ["Verify SSL", cfg.satusehat.verify_ssl ? "Ya" : "Tidak"],
        ]);
      }
      if (cfg.orthanc) {
        const rawOrthancUrl = String(cfg.orthanc.url || "").trim().replace(/\/+$/, "");
        const orthancAddr = rawOrthancUrl
          ? (/:\d+$/.test(rawOrthancUrl) ? rawOrthancUrl : `${rawOrthancUrl}:${cfg.orthanc.port}`)
          : "Kosong";
        fill("cfg-orthanc-list", [
          ["Auto-Sync", cfg.orthanc.enabled ? "Aktif" : "Nonaktif"],
          ["URL / Port", orthancAddr],
          ["Username", cfg.orthanc.has_username ? "Tersedia (tersembunyi)" : "Kosong"],
          ["Password", cfg.orthanc.has_password ? "Tersedia (tersembunyi)" : "Kosong"],
          ["Modality", cfg.orthanc.modality || "DICOMROUTER"],
          ["Verify SSL", cfg.orthanc.verify_ssl ? "Ya" : "Tidak"],
        ]);
      }
      fill("cfg-sync-list", [
        ["Interval Sync", `${cfg.sync.interval_minutes} menit`],
        ["Detik Trigger", `${cfg.sync.trigger_second}`],
        ["Jam Reset Harian", cfg.sync.daily_reset_time],
        ["Maks Baris Log", cfg.ui.max_log_lines],
      ]);
    } catch (_err) {}
  }

  async function runDiag(endpoint, label) {
    const st = document.getElementById("diag-status-label");
    const box = document.getElementById("diag-detail-box");
    st.textContent = `Menguji ${label}...`;
    st.className = "hint";
    box.classList.add("hidden");
    try {
      const res = await api(endpoint);
      st.textContent = `[${res.ok ? "OK" : "Gagal"}] ${res.message}`;
      st.className = res.ok ? "hint ok" : "hint error";
      if (res.detail) {
        box.textContent = res.detail;
        box.classList.remove("hidden");
      }
    } catch (err) {
      st.textContent = `Error: ${err.message}`;
      st.className = "hint error";
    }
  }

  document.getElementById("diag-db-btn").addEventListener("click", () => runDiag("/api/diagnostics/db", "koneksi database"));
  document.getElementById("diag-bpjs-btn").addEventListener("click", () => runDiag("/api/diagnostics/bpjs", "koneksi BPJS"));
  document.getElementById("diag-aplicares-btn").addEventListener("click", () => runDiag("/api/diagnostics/aplicares", "koneksi Aplicares"));
  document.getElementById("diag-satusehat-btn").addEventListener("click", () => runDiag("/api/diagnostics/satusehat", "koneksi Satu Sehat"));
  document.getElementById("diag-orthanc-btn").addEventListener("click", () => runDiag("/api/diagnostics/orthanc", "koneksi Orthanc"));
  document.getElementById("diag-mapping-btn").addEventListener("click", () => runDiag("/api/diagnostics/mapping", "mapping DB"));

  // Server BPJS Panels (Dashboard, Pendaftaran, Jadwal HFIS)
  const dashMode = document.getElementById("dash-mode");
  const dashTgl = document.getElementById("dash-tgl");
  const dashBulan = document.getElementById("dash-bulan");
  const dashTahun = document.getElementById("dash-tahun");
  const pendMode = document.getElementById("pend-mode");
  const pendTgl = document.getElementById("pend-tgl");
  const jadTgl = document.getElementById("jad-tgl");
  const nowDt = new Date();
  dashTgl.value = t0;
  dashBulan.value = String(nowDt.getMonth() + 1);
  dashTahun.value = String(nowDt.getFullYear());
  pendTgl.value = t0;
  jadTgl.value = t0;

  bindTabButtons(".bpjs-tab-btn", (btn) => {
    document.querySelectorAll(".bpjs-panel").forEach((p) => p.classList.add("hidden"));
    document.getElementById(`bpjs-panel-${btn.dataset.bpjsTab}`).classList.remove("hidden");
    refreshScrollTriggers();
  });

  dashMode.addEventListener("change", () => {
    const isMonth = dashMode.value === "bulan";
    dashTgl.classList.toggle("hidden", isMonth);
    dashBulan.classList.toggle("hidden", !isMonth);
    dashTahun.classList.toggle("hidden", !isMonth);
  });
  pendMode.addEventListener("change", () => {
    pendTgl.disabled = pendMode.value === "aktif";
  });

  document.getElementById("dash-load-btn").addEventListener("click", async () => {
    const st = document.getElementById("dash-status");
    const tbody = document.getElementById("dash-tbody");
    st.textContent = "Memuat dashboard BPJS...";
    st.className = "hint";
    try {
      const waktu = document.getElementById("dash-waktu").value;
      const qs = dashMode.value === "bulan"
        ? `mode=bulan&bulan=${encodeURIComponent(dashBulan.value)}&tahun=${encodeURIComponent(dashTahun.value)}&waktu=${encodeURIComponent(waktu)}`
        : `mode=tanggal&tanggal=${encodeURIComponent(dashTgl.value)}&waktu=${encodeURIComponent(waktu)}`;
      const res = await api(`/api/bpjs/dashboard?${qs}`);
      const items = res.items || [];
      tbody.innerHTML = items.map((r) => {
        const avgs = [1, 2, 3, 4, 5, 6].map((i) => r[`avg_waktu_task${i}`] ?? 0).join(" / ");
        return `<tr>
          <td>${esc(r.tanggal || "-")}</td><td>${esc(r.kodepoli || "-")}</td><td>${esc(r.namapoli || "-")}</td>
          <td>${esc(r.jumlah_antrean ?? 0)}</td>
          <td>${esc(r.waktu_task1 ?? 0)}</td><td>${esc(r.waktu_task2 ?? 0)}</td><td>${esc(r.waktu_task3 ?? 0)}</td>
          <td>${esc(r.waktu_task4 ?? 0)}</td><td>${esc(r.waktu_task5 ?? 0)}</td><td>${esc(r.waktu_task6 ?? 0)}</td>
          <td>${esc(avgs)}</td>
        </tr>`;
      }).join("");
      st.textContent = res.ok ? `Dashboard dimuat (${items.length} poli).` : `BPJS (${res.code}): ${res.message}`;
      st.className = res.ok ? "hint ok" : "hint error";
      refreshScrollTriggers();
    } catch (err) {
      st.textContent = `Error: ${err.message}`;
      st.className = "hint error";
    }
  });

  let cachedPendItems = [];
  function renderPendTable() {
    const q = document.getElementById("pend-search").value.trim().toLowerCase();
    const rows = q
      ? cachedPendItems.filter((r) => Object.values(r).some((v) => v != null && String(v).toLowerCase().includes(q)))
      : cachedPendItems;
    const tbody = document.getElementById("pend-tbody");
    tbody.innerHTML = rows.map((r) => {
      const loc = String(r.local_status || "-");
      const cls = loc.startsWith("Belum") ? "badge badge-err" : loc.startsWith("Batal") ? "badge badge-warn" : "badge badge-ok";
      return `<tr>
        <td>${esc(r.kodebooking || "-")}</td><td>${esc(r.tanggal || "-")}</td><td>${esc(r.kodepoli || "-")}</td>
        <td>${esc(r.kodedokter ?? "-")}</td><td>${esc(r.noantrean || "-")}</td><td>${esc(r.norekammedis || "-")}</td>
        <td>${esc(r.sumberdata || "-")}</td><td>${esc(r.status || "-")}</td>
        <td><span class="${cls}">${esc(loc)}</span></td><td>${esc(r.local_no_rawat || "-")}</td>
      </tr>`;
    }).join("");
  }
  document.getElementById("pend-search").addEventListener("input", renderPendTable);

  document.getElementById("pend-load-btn").addEventListener("click", async () => {
    const st = document.getElementById("pend-status");
    st.textContent = "Memuat pendaftaran BPJS...";
    st.className = "hint";
    try {
      const qs = pendMode.value === "aktif"
        ? "mode=aktif"
        : `mode=tanggal&tanggal=${encodeURIComponent(pendTgl.value)}`;
      const res = await api(`/api/bpjs/pendaftaran?${qs}`);
      cachedPendItems = res.items || [];
      renderPendTable();
      const warn = res.warning ? ` (${res.warning})` : "";
      st.textContent = res.ok
        ? `Pendaftaran BPJS dimuat (${cachedPendItems.length} antrean)${warn}.`
        : `BPJS (${res.code}): ${res.message}`;
      st.className = res.ok ? "hint ok" : "hint error";
      refreshScrollTriggers();
    } catch (err) {
      st.textContent = `Error: ${err.message}`;
      st.className = "hint error";
    }
  });

  document.getElementById("jad-load-btn").addEventListener("click", async () => {
    const st = document.getElementById("jad-status");
    const poli = document.getElementById("jad-poli").value.trim().toUpperCase();
    if (!poli) {
      st.textContent = "Masukkan Kode Poli BPJS terlebih dahulu (mis. ANA).";
      st.className = "hint error";
      return;
    }
    st.textContent = `Mengecek jadwal HFIS ${poli}...`;
    st.className = "hint";
    try {
      const res = await api(`/api/bpjs/jadwal?kodepoli=${encodeURIComponent(poli)}&tanggal=${encodeURIComponent(jadTgl.value)}`);
      const items = res.items || [];
      document.getElementById("jad-tbody").innerHTML = items.map((r) => {
        const m = String(r.khanza_match || "-");
        const cls = m === "Cocok" ? "badge badge-ok" : m.startsWith("Jam") ? "badge badge-warn" : "badge badge-err";
        return `<tr>
          <td>${esc(r.kodedokter ?? "-")}</td><td>${esc(r.namadokter || "-")}</td>
          <td>${esc(r.namahari || r.hari || "-")}</td><td>${esc(r.jadwal || "-")}</td>
          <td>${esc(r.kapasitaspasien ?? "-")}</td><td>${r.libur ? "Ya" : "Tidak"}</td>
          <td><span class="${cls}">${esc(m)}</span></td>
        </tr>`;
      }).join("");
      document.getElementById("jad-khanza-tbody").innerHTML = (res.khanza_items || []).map((k) => `<tr>
        <td>${esc(k.hari_kerja || "-")}</td><td>${esc(k.nm_dokter || "-")}</td>
        <td>${esc(k.kd_dokter_bpjs || "-")}</td><td>${esc(k.nm_poli || "-")}</td>
        <td>${esc(k.jam_mulai || "-")}</td><td>${esc(k.jam_selesai || "-")}</td>
        <td>${esc(k.kuota ?? "-")}</td>
      </tr>`).join("");
      const warn = res.warning ? ` (${res.warning})` : "";
      st.textContent = res.ok
        ? `Jadwal HFIS ${poli} (${res.hari_kerja}): ${items.length} entri${warn}.`
        : `BPJS (${res.code}): ${res.message}`;
      st.className = res.ok ? "hint ok" : "hint error";
      refreshScrollTriggers();
      st.className = res.ok ? "hint ok" : "hint error";
    } catch (err) {
      st.textContent = `Error: ${err.message}`;
      st.className = "hint error";
    }
  });

  // Aplicares Bed Availability
  let cachedAplicaresItems = [];
  let cachedAplicaresOptions = [];
  let aplicaresModalMode = "create";

  function aplicaresBadgeClass(status) {
    if (status === "Cocok") return "badge badge-ok";
    if (status === "Perlu Sync") return "badge badge-warn";
    if (status === "Belum di BPJS" || status === "Hanya di BPJS") return "badge badge-err";
    return "badge badge-muted";
  }

  function fmtBpjsLastUpdate(raw) {
    const text = String(raw ?? "").trim();
    if (!text) return "-";
    if (/^\d{10,13}$/.test(text)) {
      const ms = text.length === 10 ? Number(text) * 1000 : Number(text);
      const d = new Date(ms);
      if (!Number.isNaN(d.getTime())) {
        const p = (n) => String(n).padStart(2, "0");
        return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
      }
    }
    return text;
  }

  function renderAplicaresTable() {
    const q = document.getElementById("ap-search").value.trim().toLowerCase();
    const stFilter = document.getElementById("ap-status-filter").value;
    const rows = cachedAplicaresItems.filter((r) => {
      if (stFilter !== "ALL" && r.match_status !== stFilter) return false;
      if (q) {
        const hay = [r.kodekelas, r.koderuang, r.namaruang, r.kelas, r.match_status]
          .filter(Boolean)
          .join(" ")
          .toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });

    const tbody = document.getElementById("ap-tbody");
    tbody.replaceChildren();
    const frag = document.createDocumentFragment();

    for (const r of rows) {
      const tr = document.createElement("tr");
      const capRs = r.kapasitas_rs ?? "-";
      const avRs = r.tersedia_rs ?? "-";
      const capBpjs = r.bpjs_kapasitas ?? "-";
      const avBpjs = r.bpjs_tersedia ?? "-";
      tr.innerHTML = `
        <td class="mono">${esc(r.kodekelas)}</td>
        <td class="mono">${esc(r.koderuang)}</td>
        <td>${esc(r.namaruang || "-")}</td>
        <td>${esc(r.kelas || "-")}</td>
        <td class="mono">${esc(capRs)}</td>
        <td class="mono">${esc(avRs)}</td>
        <td class="mono">${esc(capBpjs)}</td>
        <td class="mono">${esc(avBpjs)}</td>
        <td class="mono">${esc(fmtBpjsLastUpdate(r.bpjs_lastupdate))}</td>
        <td><span class="${aplicaresBadgeClass(r.match_status)}">${esc(r.match_status)}</span></td>
        <td></td>
      `;

      const actionCell = tr.lastElementChild;
      const group = document.createElement("div");
      group.className = "action-group";

      if (r.in_local) {
        const btnAction = document.createElement("button");
        btnAction.type = "button";
        btnAction.className = "btn btn-sm";
        btnAction.textContent = r.in_bpjs ? "Update" : "Create";
        btnAction.addEventListener("click", () => {
          openAplicaresRoomModal(r.in_bpjs ? "update" : "create", {
            kodekelas: r.kodekelas,
            koderuang: r.koderuang,
            namaruang: r.namaruang,
            kelas: r.kelas,
            kapasitas: r.kapasitas_rs ?? 0,
            tersedia: r.tersedia_rs ?? 0,
            save_local: true,
          });
        });
        group.appendChild(btnAction);
      }

      if (r.in_bpjs) {
        const btnDel = document.createElement("button");
        btnDel.type = "button";
        btnDel.className = "btn btn-sm btn-danger";
        btnDel.textContent = "Hapus";
        btnDel.addEventListener("click", async () => {
          const msg = r.in_local
            ? `Hapus ruangan ${r.kodekelas} (${r.namaruang || r.koderuang}) dari server BPJS Aplicares?`
            : `Hapus ruangan ${r.kodekelas} (${r.koderuang}) yang hanya ada di BPJS?`;
          if (!window.confirm(msg)) return;
          const banner = document.getElementById("ap-status-banner");
          banner.className = "card banner";
          banner.textContent = `Menghapus ${r.kodekelas}/${r.koderuang} di BPJS Aplicares...`;
          try {
            const res = await api("/api/aplicares/rooms/delete", {
              method: "POST",
              body: JSON.stringify({
                kodekelas: r.kodekelas,
                koderuang: r.koderuang,
                delete_local: false,
              }),
            });
            banner.className = res.ok ? "card banner ok" : "card banner error";
            banner.textContent = res.ok
              ? `Ruangan ${r.kodekelas}/${r.koderuang} berhasil dihapus dari BPJS (${res.message}).`
              : `Gagal hapus di BPJS (${res.code}): ${res.message}`;
            if (res.ok) await loadAplicaresRooms();
          } catch (err) {
            banner.className = "card banner error";
            banner.textContent = `Error hapus: ${err.message}`;
          }
        });
        group.appendChild(btnDel);
      }

      actionCell.appendChild(group);
      frag.appendChild(tr);
    }

    tbody.appendChild(frag);
    refreshScrollTriggers();
  }

  async function loadAplicaresRooms() {
    const btn = document.getElementById("ap-load-btn");
    const banner = document.getElementById("ap-status-banner");
    btn.disabled = true;
    banner.className = "card banner";
    banner.textContent = "Memuat data kamar Khanza & kroscek server BPJS Aplicares...";
    try {
      const res = await api("/api/aplicares/rooms");
      state.aplicaresLoadedOnce = true;
      cachedAplicaresItems = res.items || [];
      cachedAplicaresOptions = res.options || [];

      document.getElementById("ap-ppk-pill").textContent = `PPK: ${res.kode_ppk || "-"}`;
      const enPill = document.getElementById("ap-enabled-pill");
      enPill.textContent = res.enabled ? "Auto-Sync: Aktif" : "Auto-Sync: Nonaktif";
      enPill.className = `pill ${res.enabled ? "pill-ok" : "pill-neutral"}`;

      const counts = res.counts || {};
      document.getElementById("ap-metric-total").textContent = counts.total ?? 0;
      document.getElementById("ap-metric-cocok").textContent = counts.cocok ?? 0;
      document.getElementById("ap-metric-diff").textContent = counts.perlu_sync ?? 0;
      document.getElementById("ap-metric-unmatched").textContent =
        (counts.belum_di_bpjs ?? 0) + (counts.hanya_di_bpjs ?? 0);

      const optSel = document.getElementById("ap-form-option");
      optSel.innerHTML =
        `<option value="">-- Pilih dari kamar aktif Khanza --</option>` +
        cachedAplicaresOptions
          .map((o, idx) =>
            `<option value="${idx}">${esc(o.nm_bangsal)} (${esc(o.kd_bangsal)}) — ${esc(o.kelas)} [${esc(o.tersedia_live)}/${esc(o.kapasitas_live)}]</option>`
          )
          .join("");

      banner.className = res.bpjs_ok ? "card banner ok" : "card banner error";
      banner.textContent = res.bpjs_message || "Data lokal dimuat.";
      renderAplicaresTable();
    } catch (err) {
      banner.className = "card banner error";
      banner.textContent = `Gagal memuat Aplicares: ${err.message}`;
    } finally {
      btn.disabled = false;
    }
  }

  document.getElementById("ap-load-btn").addEventListener("click", loadAplicaresRooms);
  document.getElementById("ap-search").addEventListener("input", renderAplicaresTable);
  document.getElementById("ap-status-filter").addEventListener("change", renderAplicaresTable);

  document.getElementById("ap-sync-btn").addEventListener("click", async () => {
    const btn = document.getElementById("ap-sync-btn");
    const banner = document.getElementById("ap-status-banner");
    btn.disabled = true;
    banner.className = "card banner";
    banner.textContent = "Menyinkronkan seluruh ketersediaan bed ke BPJS Aplicares...";
    try {
      const res = await api("/api/aplicares/sync", { method: "POST" });
      banner.className = res.ok ? "card banner ok" : "card banner error";
      banner.textContent = res.message || "Sync selesai.";
      await loadAplicaresRooms();
    } catch (err) {
      banner.className = "card banner error";
      banner.textContent = `Gagal sync Aplicares: ${err.message}`;
    } finally {
      btn.disabled = false;
    }
  });

  const apRoomModal = document.getElementById("aplicares-room-modal");
  const closeApRoomModal = () => apRoomModal.classList.add("hidden");
  document.getElementById("ap-room-close-top").addEventListener("click", closeApRoomModal);
  document.getElementById("ap-room-close-btn").addEventListener("click", closeApRoomModal);

  function openAplicaresRoomModal(mode, prefill = {}) {
    aplicaresModalMode = mode === "update" ? "update" : "create";
    document.getElementById("ap-room-modal-title").textContent =
      aplicaresModalMode === "update" ? "Update Bed Aplicares" : "Tambah / Create Ruangan Aplicares";
    document.getElementById("ap-room-submit-btn").textContent =
      aplicaresModalMode === "update" ? "Kirim Update ke BPJS" : "Kirim Create ke BPJS";
    document.getElementById("ap-form-option").value = "";
    document.getElementById("ap-form-kodekelas").value = prefill.kodekelas || "";
    document.getElementById("ap-form-koderuang").value = prefill.koderuang || "";
    document.getElementById("ap-form-namaruang").value = prefill.namaruang || "";
    document.getElementById("ap-form-kelas").value = prefill.kelas || "";
    document.getElementById("ap-form-kapasitas").value = prefill.kapasitas ?? 0;
    document.getElementById("ap-form-tersedia").value = prefill.tersedia ?? 0;
    document.getElementById("ap-form-save-local").checked = prefill.save_local !== false;
    const st = document.getElementById("ap-room-modal-status");
    st.className = "hint";
    st.textContent = "Periksa kode kelas Aplicares dan kapasitas lalu kirim.";
    apRoomModal.classList.remove("hidden");
  }

  document.getElementById("ap-create-btn").addEventListener("click", () => {
    openAplicaresRoomModal("create");
  });

  document.getElementById("ap-form-option").addEventListener("change", (ev) => {
    const idx = ev.target.value;
    if (idx === "" || !cachedAplicaresOptions[Number(idx)]) return;
    const opt = cachedAplicaresOptions[Number(idx)];
    document.getElementById("ap-form-koderuang").value = opt.kd_bangsal || "";
    document.getElementById("ap-form-namaruang").value = opt.nm_bangsal || "";
    document.getElementById("ap-form-kelas").value = opt.kelas || "";
    document.getElementById("ap-form-kapasitas").value = opt.kapasitas_live ?? 0;
    document.getElementById("ap-form-tersedia").value = opt.tersedia_live ?? 0;
  });

  document.getElementById("ap-room-submit-btn").addEventListener("click", async () => {
    const st = document.getElementById("ap-room-modal-status");
    const body = {
      kodekelas: document.getElementById("ap-form-kodekelas").value.trim(),
      koderuang: document.getElementById("ap-form-koderuang").value.trim(),
      namaruang: document.getElementById("ap-form-namaruang").value.trim(),
      kelas: document.getElementById("ap-form-kelas").value,
      kapasitas: Number(document.getElementById("ap-form-kapasitas").value || 0),
      tersedia: Number(document.getElementById("ap-form-tersedia").value || 0),
      save_local: document.getElementById("ap-form-save-local").checked,
    };
    if (!body.kodekelas || !body.koderuang || !body.namaruang) {
      st.className = "hint error";
      st.textContent = "Kode kelas, kode ruang, dan nama ruang wajib diisi.";
      return;
    }
    st.className = "hint";
    st.textContent = `Mengirim ${aplicaresModalMode} ke BPJS Aplicares...`;
    try {
      const endpoint =
        aplicaresModalMode === "update" ? "/api/aplicares/rooms/update" : "/api/aplicares/rooms/create";
      const res = await api(endpoint, { method: "POST", body: JSON.stringify(body) });
      st.className = res.ok ? "hint ok" : "hint error";
      const note = res.local_note ? ` (${res.local_note})` : "";
      st.textContent = res.ok
        ? `Berhasil (${res.code}): ${res.message}${note}`
        : `BPJS menolak (${res.code}): ${res.message}`;
      if (res.ok) {
        await loadAplicaresRooms();
      }
    } catch (err) {
      st.className = "hint error";
      st.textContent = `Error: ${err.message}`;
    }
  });

  const apRefModal = document.getElementById("aplicares-ref-modal");
  const closeApRefModal = () => apRefModal.classList.add("hidden");
  document.getElementById("ap-ref-close-top").addEventListener("click", closeApRefModal);
  document.getElementById("ap-ref-close-btn").addEventListener("click", closeApRefModal);

  document.getElementById("ap-ref-btn").addEventListener("click", async () => {
    const st = document.getElementById("ap-ref-status");
    const tbody = document.getElementById("ap-ref-tbody");
    st.className = "hint";
    st.textContent = "Mengambil referensi kelas dari BPJS Aplicares...";
    tbody.innerHTML = "";
    apRefModal.classList.remove("hidden");
    try {
      const res = await api("/api/aplicares/ref-kelas");
      const items = res.items || [];
      tbody.innerHTML = items
        .map((it) => `<tr><td class="mono">${esc(it.kodekelas || "-")}</td><td>${esc(it.namakelas || "-")}</td></tr>`)
        .join("");
      document.getElementById("ap-kelas-datalist").innerHTML = items
        .map((it) => `<option value="${esc(it.kodekelas || "")}">${esc(it.namakelas || "")}</option>`)
        .join("");
      st.className = res.ok ? "hint ok" : "hint error";
      st.textContent = res.ok
        ? `Ditemukan ${items.length} referensi kelas.`
        : `BPJS (${res.code}): ${res.message}`;
    } catch (err) {
      st.className = "hint error";
      st.textContent = `Error: ${err.message}`;
    }
  });

  // Kemenkes Satu Sehat (Stage 1)
  function renderSatuSehatLogs() {
    const viewer = document.getElementById("ss-log-viewer");
    const countEl = document.getElementById("ss-log-count");
    const tabBtn = document.getElementById("ss-tab-logs-btn");
    const searchEl = document.getElementById("ss-log-search");
    if (!viewer) return;
    const ssLogs = state.logs.filter((e) => String(e.category || "").toLowerCase() === "satusehat");
    if (tabBtn) tabBtn.textContent = `Live Log Pengiriman (${ssLogs.length})`;
    if (state.activePage !== "satusehat" || state.activeSsTab !== "logs") return;
    const q = searchEl ? searchEl.value.trim().toLowerCase() : "";
    const shown = q ? ssLogs.filter((e) => formatLogLine(e).toLowerCase().includes(q)) : ssLogs;
    appendLogDom(viewer, shown);
    if (countEl) countEl.textContent = `${shown.length} log`;
    viewer.scrollTop = viewer.scrollHeight;
  }

  function renderSatuSehatVisits() {
    const tbody = document.getElementById("ss-visits-tbody");
    if (!tbody) return;
    const q = (document.getElementById("ss-visit-search")?.value || "").trim().toLowerCase();
    const stFilter = document.getElementById("ss-visit-status-filter")?.value || "ALL";
    const rows = state.ssVisits.filter((r) => {
      if (stFilter !== "ALL" && r.status_kirim !== stFilter) return false;
      if (q) {
        const hay = [r.no_rawat, r.no_rkm_medis, r.nm_pasien, r.nm_poli, r.id_encounter, r.encounter_status, r.catatan]
          .filter(Boolean).join(" ").toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });
    tbody.innerHTML = rows.map((r) => {
      const cls = r.status_kirim === "Lengkap"
        ? "badge badge-ok"
        : r.status_kirim === "Sebagian" || r.status_kirim === "Pending"
          ? "badge badge-warn"
          : r.status_kirim === "Kendala Mapping/NIK"
            ? "badge badge-err"
            : "badge badge-muted";
      const encStatusBadge = r.id_encounter
        ? (r.encounter_status === "finished"
            ? `<div class="hint"><span class="badge badge-ok">finished</span></div>`
            : `<div class="hint"><span class="badge badge-warn">arrived</span></div>`)
        : "";
      return `<tr>
        <td class="mono">${esc(r.no_rawat)}</td>
        <td class="mono">${esc(r.tgl_registrasi)} ${esc(r.jam_reg)}</td>
        <td>${esc(r.nm_pasien)} <span class="hint mono">(${esc(r.no_rkm_medis)})</span></td>
        <td>${esc(r.nm_poli)}</td>
        <td class="mono">${esc(r.id_encounter || "-")}${encStatusBadge}</td>
        <td class="mono">${esc(r.diag)}</td>
        <td class="mono">${esc(r.ttv)}</td>
        <td class="mono">${esc(r.proc)}</td>
        <td class="mono">${esc(r.resep)}</td>
        <td><span class="${cls}">${esc(r.status_kirim)}</span></td>
        <td>${esc(r.catatan)}</td>
        <td>
          <div class="action-group">
            <button type="button" class="btn btn-sm ss-send-one-btn" data-nr="${esc(r.no_rawat)}">Kirim</button>
            <button type="button" class="btn btn-sm ss-view-trace-btn" data-nr="${esc(r.no_rawat)}">JSON</button>
          </div>
        </td>
      </tr>`;
    }).join("");
    refreshScrollTriggers();
  }

  const fmtJson = (val) => {
    if (val === null || val === undefined) return "null";
    if (typeof val === "string") return val;
    try {
      return JSON.stringify(val, null, 2);
    } catch (_err) {
      return String(val);
    }
  };

  const ssJsonModal = document.getElementById("ss-json-modal");
  const closeSsJsonModal = () => ssJsonModal?.classList.add("hidden");
  document.getElementById("ss-json-close-top")?.addEventListener("click", closeSsJsonModal);
  document.getElementById("ss-json-close-btn")?.addEventListener("click", closeSsJsonModal);
  ssJsonModal?.addEventListener("click", (ev) => {
    if (ev.target === ssJsonModal) closeSsJsonModal();
  });

  function openSatuSehatJsonModal(title, summaryText, traces) {
    const titleEl = document.getElementById("ss-json-title");
    const summaryEl = document.getElementById("ss-json-summary");
    const bodyEl = document.getElementById("ss-json-body");
    if (!ssJsonModal || !bodyEl) return;
    if (titleEl) titleEl.textContent = title || "Trace Payload JSON Satu Sehat";
    if (summaryEl) summaryEl.textContent = summaryText || "";
    if (!traces || traces.length === 0) {
      bodyEl.innerHTML = `<div class="card banner">Belum ada trace request/response JSON untuk kunjungan ini pada sesi saat ini. Coba klik "Kirim" untuk mengirim ulang dan merekam payload JSON.</div>`;
    } else {
      bodyEl.innerHTML = traces.map((t) => {
        const stCls = t.ok ? "badge badge-ok" : "badge badge-err";
        const stText = t.ok ? `HTTP ${t.status_code || 200} OK` : `GAGAL HTTP ${t.status_code ?? "-"}`;
        return `<div class="card" style="padding:12px;margin-bottom:10px;">
          <div style="display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:6px;">
            <span class="${stCls}">${esc(stText)}</span>
            <strong>${esc(t.resource || "-")}</strong>
            <span class="mono hint">${esc(t.method || "POST")} ${esc(t.path || "")}</span>
            <span class="mono hint">No. Rawat: ${esc(t.no_rawat || "-")}</span>
            <span class="mono hint">${esc(t.timestamp || "")}</span>
          </div>
          ${t.message ? `<div class="hint" style="margin-bottom:8px;">${esc(t.message)}</div>` : ""}
          <div class="hint" style="margin-bottom:4px;">Request JSON</div>
          <pre class="diag-box" style="margin-bottom:8px;">${esc(fmtJson(t.request_json))}</pre>
          <div class="hint" style="margin-bottom:4px;">Response JSON</div>
          <pre class="diag-box">${esc(fmtJson(t.response_json))}</pre>
        </div>`;
      }).join("");
    }
    ssJsonModal.classList.remove("hidden");
  }

  function renderSatuSehatTraces() {
    const tbody = document.getElementById("ss-traces-tbody");
    if (!tbody) return;
    const q = (document.getElementById("ss-trace-search")?.value || "").trim().toLowerCase();
    const rows = state.ssTraces.filter((t) => {
      if (!q) return true;
      const hay = [t.no_rawat, t.resource, t.method, t.path, t.message, t.status_code]
        .filter((v) => v !== null && v !== undefined)
        .join(" ")
        .toLowerCase();
      return hay.includes(q);
    });
    tbody.innerHTML = rows.map((t) => {
      const cls = t.ok ? "badge badge-ok" : "badge badge-err";
      const label = t.ok ? `OK ${t.status_code || 200}` : `ERR ${t.status_code ?? "-"}`;
      return `<tr>
        <td class="mono">${esc((t.timestamp || "").slice(11, 19) || t.timestamp || "-")}</td>
        <td class="mono">${esc(t.no_rawat || "-")}</td>
        <td>${esc(t.resource || "-")}</td>
        <td class="mono">${esc(t.method || "")} ${esc(t.path || "")}</td>
        <td><span class="${cls}">${esc(label)}</span></td>
        <td>${esc(t.message || "-")}</td>
        <td><button type="button" class="btn btn-sm ss-trace-open-btn" data-seq="${esc(t.seq)}">Lihat JSON</button></td>
      </tr>`;
    }).join("");
    refreshScrollTriggers();
  }

  async function loadSatuSehatTraces() {
    const btn = document.getElementById("ss-traces-load-btn");
    const errOnly = Boolean(document.getElementById("ss-trace-errors-only")?.checked);
    if (btn) btn.disabled = true;
    try {
      const qs = `errors_only=${errOnly ? "true" : "false"}&limit=100`;
      const res = await api(`/api/satusehat/traces?${qs}`);
      state.ssTracesLoadedOnce = true;
      state.ssTraces = res.items || [];
      renderSatuSehatTraces();
    } catch (_err) {
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  async function sendSingleSatuSehatVisit(noRawat, triggerBtn = null) {
    const nr = (noRawat || "").trim();
    if (!nr) return;
    const banner = document.getElementById("ss-status-banner");
    if (triggerBtn) triggerBtn.disabled = true;
    if (banner) {
      banner.className = "card banner";
      banner.textContent = `Mengirim Satu Sehat manual untuk No. Rawat ${nr}...`;
    }
    try {
      const res = await api("/api/satusehat/sync", {
        method: "POST",
        body: JSON.stringify({ mode: "full", no_rawat: nr, background: false }),
      });
      if (banner) {
        banner.className = res.failed > 0 || !res.ok ? "card banner error" : "card banner ok";
        banner.textContent = res.message || `Kirim manual ${nr}: ${res.succeeded ?? 0} berhasil, ${res.failed ?? 0} gagal.`;
      }
      openSatuSehatJsonModal(
        `Hasil Kirim Manual: ${nr}`,
        res.message || "",
        res.traces || []
      );
      loadSatuSehatSummary();
      if (state.ssVisitsLoadedOnce) loadSatuSehatVisits();
      if (state.ssTracesLoadedOnce) loadSatuSehatTraces();
    } catch (err) {
      if (banner) {
        banner.className = "card banner error";
        banner.textContent = `Gagal kirim manual ${nr}: ${err.message}`;
      }
    } finally {
      if (triggerBtn) triggerBtn.disabled = false;
    }
  }

  async function loadSatuSehatVisits() {
    const btn = document.getElementById("ss-visits-load-btn");
    const t1 = ssTgl1 ? ssTgl1.value : t0;
    const t2 = ssTgl2 ? ssTgl2.value : t0;
    if (btn) btn.disabled = true;
    try {
      const qs = `tanggal1=${encodeURIComponent(t1)}&tanggal2=${encodeURIComponent(t2)}&limit=150`;
      const res = await api(`/api/satusehat/visits?${qs}`);
      state.ssVisitsLoadedOnce = true;
      state.ssVisits = res.items || [];
      renderSatuSehatVisits();
    } catch (_err) {
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  function selectSatuSehatTab(tabName) {
    state.activeSsTab = tabName;
    document.querySelectorAll(".ss-tab-btn").forEach((b) => {
      const isMatch = b.dataset.ssTab === tabName;
      b.classList.toggle("active", isMatch);
      b.setAttribute("aria-selected", String(isMatch));
    });
    document.querySelectorAll(".ss-panel").forEach((p) => p.classList.add("hidden"));
    const target = document.getElementById(`ss-panel-${tabName}`);
    if (target) target.classList.remove("hidden");
    if (tabName === "visits" && !state.ssVisitsLoadedOnce) loadSatuSehatVisits();
    if (tabName === "traces") loadSatuSehatTraces();
    if (tabName === "logs") renderSatuSehatLogs();
    refreshScrollTriggers();
  }

  bindTabButtons(".ss-tab-btn", (btn) => selectSatuSehatTab(btn.dataset.ssTab));
  document.getElementById("ss-visit-search")?.addEventListener("input", renderSatuSehatVisits);
  document.getElementById("ss-visit-status-filter")?.addEventListener("change", renderSatuSehatVisits);
  document.getElementById("ss-visits-load-btn")?.addEventListener("click", loadSatuSehatVisits);
  document.getElementById("ss-log-search")?.addEventListener("input", renderSatuSehatLogs);
  document.getElementById("ss-trace-search")?.addEventListener("input", renderSatuSehatTraces);
  document.getElementById("ss-trace-errors-only")?.addEventListener("change", loadSatuSehatTraces);
  document.getElementById("ss-traces-load-btn")?.addEventListener("click", loadSatuSehatTraces);
  document.getElementById("ss-manual-send-nr-btn")?.addEventListener("click", (ev) => {
    const input = document.getElementById("ss-manual-nr");
    sendSingleSatuSehatVisit(input?.value || "", ev.currentTarget);
  });
  document.getElementById("ss-manual-nr")?.addEventListener("keydown", (ev) => {
    if (ev.key === "Enter") {
      ev.preventDefault();
      sendSingleSatuSehatVisit(ev.currentTarget.value, document.getElementById("ss-manual-send-nr-btn"));
    }
  });
  document.getElementById("ss-visits-tbody")?.addEventListener("click", async (ev) => {
    const sendBtn = ev.target.closest(".ss-send-one-btn");
    if (sendBtn) {
      await sendSingleSatuSehatVisit(sendBtn.dataset.nr || "", sendBtn);
      return;
    }
    const viewBtn = ev.target.closest(".ss-view-trace-btn");
    if (viewBtn) {
      const nr = viewBtn.dataset.nr || "";
      viewBtn.disabled = true;
      try {
        const res = await api(`/api/satusehat/traces?no_rawat=${encodeURIComponent(nr)}&limit=50`);
        openSatuSehatJsonModal(`Trace JSON: ${nr}`, `${res.total || 0} trace tersimpan`, res.items || []);
      } catch (err) {
        openSatuSehatJsonModal(`Trace JSON: ${nr}`, `Gagal memuat trace: ${err.message}`, []);
      } finally {
        viewBtn.disabled = false;
      }
    }
  });
  document.getElementById("ss-traces-tbody")?.addEventListener("click", (ev) => {
    const btn = ev.target.closest(".ss-trace-open-btn");
    if (!btn) return;
    const seq = Number(btn.dataset.seq);
    const trace = state.ssTraces.find((item) => item.seq === seq);
    if (trace) {
      openSatuSehatJsonModal(
        `Trace ${trace.resource || "FHIR"}: ${trace.no_rawat || "-"}`,
        trace.message || "",
        [trace]
      );
    }
  });

  async function loadSatuSehatSummary() {
    const btn = document.getElementById("ss-load-btn");
    const banner = document.getElementById("ss-status-banner");
    const t1 = ssTgl1 ? ssTgl1.value : t0;
    const t2 = ssTgl2 ? ssTgl2.value : t0;
    btn.disabled = true;
    banner.className = "card banner";
    banner.textContent = "Memuat ringkasan tabel Satu Sehat dari Khanza...";
    try {
      const qs = `tanggal1=${encodeURIComponent(t1)}&tanggal2=${encodeURIComponent(t2)}`;
      const res = await api(`/api/satusehat/summary?${qs}`);
      state.satusehatLoadedOnce = true;

      const envPill = document.getElementById("ss-env-pill");
      envPill.textContent = res.environment || "STAGING";
      envPill.className = `pill ${res.environment === "PROD" ? "pill-ok" : "pill-neutral"} mono`;

      const enPill = document.getElementById("ss-enabled-pill");
      const autoActive = Boolean(res.enabled && res.has_organization_id && res.has_credentials);
      enPill.textContent = autoActive
        ? "Auto-Sync: Aktif"
        : res.enabled
          ? "Auto-Sync: Menunggu Kredensial"
          : "Auto-Sync: Nonaktif (config)";
      enPill.className = `pill ${autoActive ? "pill-ok" : "pill-neutral"}`;

      const items = res.items || [];
      const totals = res.totals || {};
      const readyCount = items.filter((it) => it.table_ready).length;
      document.getElementById("ss-metric-total").textContent = totals.total ?? 0;
      document.getElementById("ss-metric-sent").textContent = totals.sent ?? 0;
      document.getElementById("ss-metric-pending").textContent = totals.pending ?? 0;
      document.getElementById("ss-metric-tables").textContent = `${readyCount}/${items.length}`;

      const tbody = document.getElementById("ss-tbody");
      tbody.innerHTML = items.map((it) => {
        const badgeCls = !it.table_ready
          ? "badge badge-err"
          : it.pending > 0
            ? "badge badge-warn"
            : "badge badge-ok";
        const badgeLabel = !it.table_ready
          ? "Tabel Belum Ada"
          : it.pending > 0
            ? (it.blocked > 0 ? `${it.ready} siap / ${it.blocked} tertahan` : "Ada Pending")
            : "Siap / Selesai";
        const noteHtml = it.note ? `<div class="hint">${esc(it.note)}</div>` : "";
        return `<tr>
          <td>${esc(it.resource)}${noteHtml}</td>
          <td class="mono">${esc(it.table)}</td>
          <td class="mono">${esc(it.total)}</td>
          <td class="mono">${esc(it.sent)}</td>
          <td class="mono">${esc(it.pending)}</td>
          <td><span class="${badgeCls}">${esc(badgeLabel)}</span></td>
        </tr>`;
      }).join("");

      if (!res.has_organization_id || !res.has_credentials) {
        banner.className = "card banner error";
        banner.textContent = "Ringkasan lokal dimuat, tetapi Organization ID / Client ID / Client Secret Satu Sehat belum lengkap.";
      } else {
        banner.className = "card banner ok";
        const modeTxt = res.require_paid_for_encounter
          ? "Wajib Sudah Bayar"
          : "Real-Time (arrived tanpa tunggu bayar; finished saat Sudah Bayar)";
        banner.textContent = `Ringkasan Satu Sehat ${res.tanggal1}..${res.tanggal2}: ${totals.sent ?? 0} terkirim, ${totals.pending ?? 0} pending. [${modeTxt}]`;
      }
      renderSatuSehatLogs();
      if (state.ssVisitsLoadedOnce) loadSatuSehatVisits();
      if (state.ssTracesLoadedOnce) loadSatuSehatTraces();
      refreshScrollTriggers();
    } catch (err) {
      banner.className = "card banner error";
      banner.textContent = `Gagal memuat ringkasan Satu Sehat: ${err.message}`;
    } finally {
      btn.disabled = false;
    }
  }

  async function triggerSatuSehatSync(mode) {
    const fastBtn = document.getElementById("ss-fast-btn");
    const fullBtn = document.getElementById("ss-sync-btn");
    const banner = document.getElementById("ss-status-banner");
    fastBtn.disabled = true;
    fullBtn.disabled = true;
    banner.className = "card banner";
    banner.textContent = `Memulai pengiriman Satu Sehat (${mode}) di background — pantau Live Log di bawah...`;
    try {
      const res = await api("/api/satusehat/sync", {
        method: "POST",
        body: JSON.stringify({
          mode,
          tanggal1: ssTgl1 ? ssTgl1.value : null,
          tanggal2: ssTgl2 ? ssTgl2.value : null,
          background: true,
        }),
      });
      banner.className = res.ok ? "card banner ok" : "card banner error";
      banner.textContent = res.message || "Sinkronisasi Satu Sehat dimulai.";
      selectSatuSehatTab("logs");
    } catch (err) {
      banner.className = "card banner error";
      banner.textContent = `Gagal sync Satu Sehat: ${err.message}`;
      fastBtn.disabled = false;
      fullBtn.disabled = false;
    }
  }

  document.getElementById("ss-load-btn").addEventListener("click", loadSatuSehatSummary);
  document.getElementById("ss-fast-btn").addEventListener("click", () => triggerSatuSehatSync("fast"));
  document.getElementById("ss-sync-btn").addEventListener("click", () => triggerSatuSehatSync("full"));

  // GSAP + ScrollTrigger (scroll-driven progress bar, header elevation, back-to-top, one-time KPI entrance)
  function initMotion() {
    const scrollTopBtn = document.getElementById("scroll-top-btn");
    const scroller = document.getElementById("main-content");
    const headerEl = document.getElementById("app-header");
    if (scrollTopBtn && scroller) {
      scrollTopBtn.addEventListener("click", () => {
        scroller.scrollTo({ top: 0, behavior: "smooth" });
      });
    }

    if (typeof window.gsap === "undefined" || typeof window.ScrollTrigger === "undefined") {
      return;
    }

    const gsap = window.gsap;
    const ScrollTrigger = window.ScrollTrigger;
    gsap.registerPlugin(ScrollTrigger);

    const mm = gsap.matchMedia();
    mm.add("(prefers-reduced-motion: no-preference)", () => {
      // One-time load entrance for primary KPI cards (never re-triggered on scroll)
      gsap.from("#page-monitor .metric-card", {
        y: 10,
        opacity: 0,
        duration: 0.45,
        stagger: 0.05,
        ease: "power2.out",
        clearProps: "transform,opacity",
      });

      const progressBar = document.getElementById("scroll-progress-bar");
      if (scroller && document.querySelector(".content-inner") && progressBar) {
        const syncProgressVisibility = () => {
          const scrollable = scroller.scrollHeight > scroller.clientHeight + 2;
          progressBar.style.opacity = scrollable ? "1" : "0";
        };
        syncProgressVisibility();

        // Scroll-linked progress hairline under the header
        gsap.to(progressBar, {
          scaleX: 1,
          ease: "none",
          scrollTrigger: {
            id: "content-scroll-progress",
            trigger: ".content-inner",
            scroller: scroller,
            start: "top top",
            end: "bottom bottom",
            scrub: true,
            onRefresh: syncProgressVisibility,
          },
        });

        // Header elevation + back-to-top visibility based on .content scroll offset
        ScrollTrigger.create({
          id: "content-scroll-chrome",
          scroller: scroller,
          trigger: ".content-inner",
          start: "top -40",
          end: "max",
          onEnter: () => {
            if (headerEl) headerEl.classList.add("is-scrolled");
            if (scrollTopBtn) scrollTopBtn.classList.add("is-visible");
          },
          onLeaveBack: () => {
            if (headerEl) headerEl.classList.remove("is-scrolled");
            if (scrollTopBtn) scrollTopBtn.classList.remove("is-visible");
          },
        });
      }
    });
  }

  // Boot
  initMotion();
  api("/api/status").then(applySnapshot).catch(() => {});
  startSSE();
})();
