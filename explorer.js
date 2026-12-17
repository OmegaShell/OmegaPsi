(() => {
  "use strict";

  const params = new URLSearchParams(window.location.search);
  const API_BASE = (() => {
    const override = params.get("api");
    if (override !== null) return override.replace(/\/$/, "");
    if (window.location.pathname.startsWith("/psi/")) return "/psi-api";
    return "";
  })();

  const DEFAULT_ADDRESS = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t";

  const state = {
    lang: "fa",
    mode: "address", // "address" | "tx"
    currentAddress: DEFAULT_ADDRESS,
    currentTxId: null,
    activeTab: "transfers",
    txCursor: null,
    txPageNumber: 1,
    lastGraphPayload: null,
    selectedNodeId: null,
    labelCache: new Map(),
    viewTransform: { x: 0, y: 0, scale: 1 },
  };

  const I18N = {
    fa: {
      entitiesBtn: "دایرکتوری موجودیت‌ها و برچسب‌ها",
      searchBtn: "تحلیل و ردیابی",
      searchPlaceholder: "جستجوی آدرس ترون (T...)، هش تراکنش، شماره بلاک یا نام صرافی...",
      blockTitle: "بررسی بلاک (Block Inspector)",
      blkTime: "زمان بلاک",
      blkHash: "هش بلاک (Block Hash)",
      blkTransfers: "تعداد انتقال‌های تتر",
      colBlock: "بلاک",
      colFrom: "فرستنده (From)",
      colTo: "گیرنده (To)",
      colAmount: "مبلغ (USDT)",
      colKind: "نوع",
      colLegRisk: "ریسک",
      colDir: "جهت",
      colTxHash: "هش تراکنش",
      colBlockTime: "بلاک / زمان",
      colCounterparty: "طرف‌حساب و هویت (Entity)",
      colAction: "عملیات",
      colRecFrom: "دریافتی از (USDT)",
      colSentTo: "ارسالی به (USDT)",
      colTotalVol: "حجم کل (USDT)",
      colCount: "تعداد",
      quickSamples: "نمونه‌های سریع:",
      statTransfers: "کل انتقال‌های ایندکس‌شده تتر",
      statVolume: "حجم کل تجمعی (USDT)",
      statBlocks: "بلاک‌های مهروموم و منتشرشده",
      statEntities: "موجودیت‌ها / آدرس‌های برچسب‌دار",
      txKytTitle: "بررسی ریسک تراکنش (KYT Transaction Inspector)",
      addrOverviewTitle: "پروفایل آدرس و خلاصه تراکنش‌ها",
      liveBalToggle: "موجودی زنده از فول‌نود",
      kpiReceived: "مجموع دریافتی (Total In)",
      kpiSent: "مجموع ارسالی (Total Out)",
      kpiTxCount: "تعداد تراکنش / رویداد",
      kpiLiveBal: "موجودی لحظه‌ای تتر (On-Chain)",
      kyaTitle: "ارزیابی ریسک و آلودگی (KYA Haircut Score)",
      expDirectIn: "آلودگی مستقیم ورودی (1-Hop):",
      expIndirectIn: "آلودگی غیرمستقیم ورودی (2–3 Hop):",
      expOut: "ریسک خروجی (Direct + Indirect):",
      expService: "تعامل با صرافی‌ها و سرویس‌ها:",
      tabTransfers: "تراکنش‌ها (Transfers & KYT)",
      tabCounterparties: "طرف‌حساب‌های اصلی (Counterparties)",
      tabGraph: "گراف جریان پول (Flow Graph)",
      dirAll: "همه جهت‌ها (In & Out)",
      dirIn: "فقط ورودی (Incoming)",
      dirOut: "فقط خروجی (Outgoing)",
      hidePoison: "حذف اسپم ۰ تتر (Address Poisoning)",
      applyFilter: "اعمال فیلتر",
      refreshBtn: "به‌روزرسانی",
      nextPage: "صفحه بعد →",
      gDirBoth: "ورودی و خروجی (Both)",
      gDirIn: "منشأ پول (Incoming Only)",
      gDirOut: "مقصد پول (Outgoing Only)",
      gStopHubs: "توقف روی صرافی‌ها (Stop at Hubs)",
      gGroupEntity: "تجمیع بر اساس Entity",
      traceBtn: "ترسیم گراف",
      legTarget: "آدرس هدف",
      legHub: "صرافی / هاب (توقف)",
      legIllicit: "تحریمی / بلک‌لیست / اسکم",
      legUnknown: "ناشناس",
      inspectorTitle: "بازرس گره و مسیر (Node Inspector)",
      pivotBtn: "ردیابی این آدرس",
      modalTitle: "دایرکتوری موجودیت‌ها (Entities) و ورود دیتاست جدید",
    },
    en: {
      entitiesBtn: "Entities & Labels Directory",
      searchBtn: "Analyze & Trace",
      searchPlaceholder: "Search TRON address (T...), Tx Hash, Block Height, or Entity...",
      blockTitle: "Block Inspector",
      blkTime: "Block Timestamp",
      blkHash: "Block Hash",
      blkTransfers: "USDT Transfers in Block",
      colBlock: "Block",
      colFrom: "From",
      colTo: "To",
      colAmount: "Amount (USDT)",
      colKind: "Kind",
      colLegRisk: "Risk",
      colDir: "Direction",
      colTxHash: "Transaction Hash",
      colBlockTime: "Block / Time",
      colCounterparty: "Counterparty & Entity",
      colAction: "Action",
      colRecFrom: "Received From (USDT)",
      colSentTo: "Sent To (USDT)",
      colTotalVol: "Total Volume (USDT)",
      colCount: "Events",
      quickSamples: "Quick presets:",
      statTransfers: "Indexed USDT Transfers",
      statVolume: "Cumulative Volume (USDT)",
      statBlocks: "Sealed & Published Blocks",
      statEntities: "Entities / Attributed Addresses",
      txKytTitle: "KYT Transaction Risk Inspector",
      addrOverviewTitle: "Address Profile & Activity Summary",
      liveBalToggle: "Live FullNode Balance",
      kpiReceived: "Total Received (In)",
      kpiSent: "Total Sent (Out)",
      kpiTxCount: "Transactions / Events",
      kpiLiveBal: "Live On-Chain USDT Balance",
      kyaTitle: "KYA Risk & Taint Assessment (Haircut)",
      expDirectIn: "Direct Illicit In (1-Hop):",
      expIndirectIn: "Indirect Illicit In (2–3 Hops):",
      expOut: "Outgoing Risk Exposure:",
      expService: "Verified Exchange / Service Share:",
      tabTransfers: "Transfers & KYT",
      tabCounterparties: "Top Counterparties",
      tabGraph: "Interactive Flow Graph",
      dirAll: "All Directions (In & Out)",
      dirIn: "Incoming Only",
      dirOut: "Outgoing Only",
      hidePoison: "Hide 0-USDT Spam (Address Poisoning)",
      applyFilter: "Apply Filter",
      refreshBtn: "Refresh",
      nextPage: "Next Page →",
      gDirBoth: "Both Directions",
      gDirIn: "Source of Funds (Incoming)",
      gDirOut: "Destination of Funds (Outgoing)",
      gStopHubs: "Stop at Exchange Hubs",
      gGroupEntity: "Group by Entity",
      traceBtn: "Trace Graph",
      legTarget: "Target Address",
      legHub: "Exchange / Hub (Cutoff)",
      legIllicit: "Sanctioned / Blacklist / Scam",
      legUnknown: "Unattributed",
      inspectorTitle: "Node & Flow Inspector",
      pivotBtn: "Pivot & Trace Address",
      modalTitle: "Entities Directory & Dataset Importer",
    },
  };

  function $(id) {
    return document.getElementById(id);
  }

  function escapeHtml(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function shortAddr(addr) {
    if (!addr || addr.length <= 14) return addr || "";
    return `${addr.slice(0, 7)}...${addr.slice(-6)}`;
  }

  function formatInt(n) {
    if (n === null || n === undefined) return "—";
    try {
      return BigInt(n).toLocaleString("en-US");
    } catch {
      return Number(n).toLocaleString("en-US");
    }
  }

  function formatUsdt(rawStr, { compact = false, maxDecimals = 6 } = {}) {
    if (rawStr === null || rawStr === undefined) return "—";
    let val;
    try {
      val = BigInt(rawStr);
    } catch {
      return String(rawStr);
    }
    const neg = val < 0n;
    if (neg) val = -val;
    const scale = 1000000n;
    const whole = val / scale;
    const frac = val % scale;

    if (compact) {
      const wholeNum = Number(whole);
      if (wholeNum >= 1e12) return `${neg ? "-" : ""}${(wholeNum / 1e12).toFixed(2)}T USDT`;
      if (wholeNum >= 1e9) return `${neg ? "-" : ""}${(wholeNum / 1e9).toFixed(2)}B USDT`;
      if (wholeNum >= 1e6) return `${neg ? "-" : ""}${(wholeNum / 1e6).toFixed(2)}M USDT`;
      if (wholeNum >= 1e3) return `${neg ? "-" : ""}${(wholeNum / 1e3).toFixed(2)}K USDT`;
    }

    const wholeFmt = whole.toLocaleString("en-US");
    if (frac === 0n || maxDecimals <= 0) {
      return `${neg ? "-" : ""}${wholeFmt} USDT`;
    }
    let fracStr = frac.toString().padStart(6, "0").slice(0, maxDecimals).replace(/0+$/, "");
    return fracStr ? `${neg ? "-" : ""}${wholeFmt}.${fracStr} USDT` : `${neg ? "-" : ""}${wholeFmt} USDT`;
  }

  function parseUsdtToRaw(inputVal) {
    const clean = String(inputVal || "").trim();
    if (!clean) return null;
    const parts = clean.split(".");
    if (parts.length > 2) return null;
    const whole = parts[0].replace(/[^0-9]/g, "") || "0";
    const frac = (parts[1] || "").replace(/[^0-9]/g, "").padEnd(6, "0").slice(0, 6);
    try {
      return (BigInt(whole) * 1000000n + BigInt(frac)).toString();
    } catch {
      return null;
    }
  }

  function formatTs(tsMs) {
    if (!tsMs) return "—";
    try {
      const d = new Date(Number(tsMs));
      return d.toISOString().replace("T", " ").slice(0, 19) + " UTC";
    } catch {
      return String(tsMs);
    }
  }

  async function apiGet(path) {
    const res = await fetch(`${API_BASE}${path}`, {
      headers: { Accept: "application/json" },
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      throw new Error(data.message || data.error || `HTTP ${res.status}`);
    }
    return data;
  }

  function showError(msg) {
    const el = $("error-banner");
    if (!msg) {
      el.classList.add("hidden");
      el.textContent = "";
      return;
    }
    el.textContent = msg;
    el.classList.remove("hidden");
  }

  function applyLang(lang) {
    state.lang = lang;
    const isFa = lang === "fa";
    document.documentElement.lang = lang;
    document.documentElement.dir = isFa ? "rtl" : "ltr";
    const dict = I18N[lang] || I18N.fa;
    document.querySelectorAll("[data-i18n]").forEach((el) => {
      const k = el.getAttribute("data-i18n");
      if (dict[k]) el.textContent = dict[k];
    });
    document.querySelectorAll("[data-i18n-placeholder]").forEach((el) => {
      const k = el.getAttribute("data-i18n-placeholder");
      if (dict[k]) el.setAttribute("placeholder", dict[k]);
    });
  }

  async function ensureLabelsCached(addresses) {
    const missing = [...new Set(addresses)].filter((a) => a && !state.labelCache.has(a));
    if (!missing.length) return;
    await Promise.all(
      missing.slice(0, 40).map(async (addr) => {
        try {
          const data = await apiGet(`/v1/psi/address/${encodeURIComponent(addr)}/labels`);
          state.labelCache.set(addr, data.resolved || null);
        } catch {
          state.labelCache.set(addr, null);
        }
      })
    );
  }

  function renderEntityChip(addr, resolvedOverride = undefined) {
    const res = resolvedOverride !== undefined ? resolvedOverride : state.labelCache.get(addr);
    if (!res || !res.entity) return "";
    const ent = res.entity;
    const cat = ent.category || "unknown";
    const meta = ent.metadata || {};
    const jur = meta.jurisdiction ? ` [${meta.jurisdiction}]` : "";
    const hubTag = res.is_hub ? " • HUB" : "";
    return `<span class="ebadge ${escapeHtml(cat)}">${escapeHtml(ent.display_name || ent.slug)}${escapeHtml(jur)}${hubTag}</span>`;
  }

  async function loadGlobalStats() {
    try {
      const st = await apiGet("/v1/psi/stats");
      $("st-transfers").textContent = formatInt(st.transfer_count);
      $("st-volume").textContent = formatUsdt(st.total_volume_raw, { compact: true });
      const cov = st.coverage || {};
      $("st-blocks").textContent = `${formatInt(cov.published_block_count)} (${st.sealed_range_count || 0} sealed)`;
      $("st-entities").textContent = `${formatInt(st.entities_count)} / ${formatInt(st.labeled_addresses_count)}`;
      if (cov.node_solidified_height) {
        $("live-tip-text").textContent = `Solidified: #${formatInt(cov.node_solidified_height)}`;
      }
      if (Array.isArray(cov.published_ranges) && cov.published_ranges.length) {
        const lastRng = cov.published_ranges[cov.published_ranges.length - 1];
        $("coverage-note").textContent = `Ranges: ${cov.published_ranges.length} | Tip: ${formatInt(lastRng[1])}`;
      }
    } catch {
      // Non-blocking telemetry
    }
  }

  async function loadAddressInvestigation(addr, { pushHistory = true } = {}) {
    showError("");
    state.mode = "address";
    state.currentAddress = addr;
    state.txCursor = null;
    state.txPageNumber = 1;

    $("tx-kyt-view").classList.add("hidden"); $("block-view")?.classList.add("hidden");
    $("address-view").classList.remove("hidden");
    $("search-input").value = addr;
    $("addr-display").textContent = addr;

    if (pushHistory) {
      const u = new URL(window.location.href);
      u.searchParams.set("address", addr);
      u.searchParams.delete("tx");
      window.history.replaceState({}, "", u.toString());
    }

    const includeLive = $("chk-live-balance").checked;
    const riskDepth = Number($("kya-depth-select").value || 3);

    try {
      const prof = await apiGet(
        `/v1/psi/tron/usdt/address/${encodeURIComponent(addr)}/profile?include_live_balance=${includeLive}&risk_depth=${riskDepth}`
      );
      const sum = prof.summary || {};
      const attr = prof.attribution || {};
      const kya = prof.kya || {};
      state.labelCache.set(addr, attr.resolved || null);

      $("kpi-in").textContent = formatUsdt(sum.total_received_raw, { compact: true });
      $("kpi-in").title = formatUsdt(sum.total_received_raw);
      $("kpi-out").textContent = formatUsdt(sum.total_sent_raw, { compact: true });
      $("kpi-out").title = formatUsdt(sum.total_sent_raw);
      $("kpi-txs").textContent = `${formatInt(sum.tx_count)} txs`;
      $("kpi-events").textContent = `Events: ${formatInt(sum.transfer_event_count)}`;
      $("kpi-first-seen").textContent = `First: ${formatTs(sum.first_seen_ts_ms)}`;
      $("kpi-last-seen").textContent = `Last: ${formatTs(sum.last_seen_ts_ms)}`;

      if (sum.live_balance) {
        $("kpi-live-bal").textContent = formatUsdt(sum.live_balance.raw_amount);
        $("kpi-live-block").textContent = `Solidified #${formatInt(sum.live_balance.block_height)}`;
      } else {
        $("kpi-live-bal").textContent = includeLive ? "0 USDT" : "— (Toggle above)";
        $("kpi-live-block").textContent = "On-chain RPC";
      }

      // Entity badges
      const badgesEl = $("entity-badges-row");
      if (attr.resolved && attr.resolved.entity) {
        const res = attr.resolved;
        const ent = res.entity;
        const meta = ent.metadata || {};
        badgesEl.innerHTML = `
          ${renderEntityChip(addr, res)}
          <span class="ebadge unknown">Role: ${escapeHtml(res.role || "unknown")}</span>
          <span class="ebadge unknown">Confidence: ${escapeHtml(res.confidence)}% (${escapeHtml(res.winning_source_key)})</span>
          ${res.is_hub ? '<span class="ebadge hub">HUB CUTOFF ACTIVE</span>' : ""}
          ${meta.website ? `<a class="ebadge unknown" href="${escapeHtml(meta.website)}" target="_blank" rel="noopener">${escapeHtml(meta.website)} ↗</a>` : ""}
        `;
      } else {
        badgesEl.innerHTML = `<span class="ebadge unknown">Unattributed Address (No Entity Label)</span>`;
      }

      // KYA Risk Card
      const score = Number(kya.risk_score || 0);
      const tier = String(kya.risk_tier || "minimal").toLowerCase();
      $("risk-score-num").textContent = String(score);
      const gauge = $("risk-gauge");
      gauge.className = `risk-gauge ${tier}`;
      const tierPill = $("risk-tier-pill");
      tierPill.className = `risk-tier-pill ${tier}`;
      tierPill.textContent = `${tier.toUpperCase()} • ${score}/100`;

      $("exp-dir-in").textContent = `${kya.direct_illicit_in_pct ?? 0}%`;
      $("exp-ind-in").textContent = `${kya.indirect_illicit_in_pct ?? 0}%`;
      const outTotal = Number(kya.direct_illicit_out_pct || 0) + Number(kya.indirect_illicit_out_pct || 0);
      $("exp-out").textContent = `${outTotal.toFixed(2)}%`;
      $("exp-svc").textContent = `${kya.service_exposure_pct ?? 0}%`;

      const indList = $("kya-indicators");
      const indicators = Array.isArray(kya.indicators) ? kya.indicators : [];
      if (indicators.length) {
        indList.innerHTML = indicators.map((i) => `<li>${escapeHtml(i)}</li>`).join("");
      } else {
        indList.innerHTML = `<li style="color:var(--green);">هیچ ارتباط مستقیمی با آدرس‌های تحریمی، فریز شده یا اسکم در ${riskDepth} هاپ یافت نشد.</li>`;
      }

      // Load active tab data
      await refreshActiveTab();
    } catch (err) {
      showError(err.message || String(err));
    }
  }

  async function loadTransfersPage(cursor = null, reset = true) {
    const addr = state.currentAddress;
    const dir = $("tx-dir-filter").value;
    const hideZero = $("chk-hide-zero").checked;
    const minUserRaw = parseUsdtToRaw($("tx-min-usdt").value);
    const minRaw = minUserRaw !== null ? minUserRaw : hideZero ? "1" : null;

    const qs = new URLSearchParams({ direction: dir, limit: "25" });
    if (minRaw !== null) qs.set("min_amount_raw", minRaw);
    if (cursor) qs.set("cursor", cursor);

    const tbody = $("transfers-tbody");
    if (reset) {
      state.txCursor = null;
      state.txPageNumber = 1;
      tbody.innerHTML = `<tr><td colspan="6" style="color:var(--muted);">در حال بارگذاری تراکنش‌ها...</td></tr>`;
    }

    let data;
    try {
      data = await apiGet(`/v1/psi/tron/usdt/address/${encodeURIComponent(addr)}/transfers?${qs}`);
    } catch (err) {
      tbody.innerHTML = `<tr><td colspan="6" style="color:var(--red);">خطا در دریافت تراکنش‌ها: ${escapeHtml(err.message)}</td></tr>`;
      return;
    }
    const items = data.items || [];
    state.txCursor = data.next_cursor || null;

    await ensureLabelsCached(items.map((x) => x.counterparty_id));

    if (!items.length) {
      tbody.innerHTML = `<tr><td colspan="6" style="color:var(--muted);">تراکنشی با این فیلتر یافت نشد.</td></tr>`;
    } else {
      tbody.innerHTML = items
        .map((row) => {
          const cp = row.counterparty_id;
          const chip = renderEntityChip(cp);
          const isZero = String(row.raw_amount) === "0";
          return `
            <tr>
              <td><span class="dir-pill ${escapeHtml(row.direction)}">${escapeHtml(row.direction)}</span></td>
              <td><button type="button" class="link-btn" data-inspect-tx="${escapeHtml(row.tx_id)}">${escapeHtml(shortAddr(row.tx_id))}</button></td>
              <td>
                <div class="mono" style="font-size:11.5px;">#${formatInt(row.block_height)}</div>
                <div style="font-size:11px;color:var(--muted);">${formatTs(row.timestamp_ms)}</div>
              </td>
              <td>
                <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;">
                  <button type="button" class="link-btn" data-pivot-addr="${escapeHtml(cp)}">${escapeHtml(shortAddr(cp))}</button>
                  ${chip}
                </div>
              </td>
              <td class="mono" style="font-weight:600;${isZero ? "color:var(--red);" : ""}">
                ${formatUsdt(row.raw_amount)}${isZero ? ' <span class="ebadge scam">0-USDT SPAM</span>' : ""}
              </td>
              <td>
                <button type="button" class="btn-ghost" style="padding:3px 8px;font-size:11px;" data-inspect-tx="${escapeHtml(row.tx_id)}">KYT</button>
              </td>
            </tr>
          `;
        })
        .join("");
    }

    $("tx-page-info").textContent = `Page ${state.txPageNumber} • Showing ${items.length} rows`;
    if (state.txCursor) {
      $("btn-next-tx-page").classList.remove("hidden");
    } else {
      $("btn-next-tx-page").classList.add("hidden");
    }
  }

  async function loadCounterparties() {
    const addr = state.currentAddress;
    const incZero = !$("chk-cp-hide-zero").checked;
    const tbody = $("counterparties-tbody");
    tbody.innerHTML = `<tr><td colspan="7" style="color:var(--muted);">در حال محاسبه طرف‌حساب‌ها...</td></tr>`;

    let data;
    try {
      data = await apiGet(`/v1/psi/tron/usdt/address/${encodeURIComponent(addr)}/counterparties?limit=25&include_zero_value=${incZero}`);
    } catch (err) {
      tbody.innerHTML = `<tr><td colspan="7" style="color:var(--red);">خطا در دریافت طرف‌حساب‌ها: ${escapeHtml(err.message)}</td></tr>`;
      return;
    }
    const list = data.counterparties || [];
    if (!list.length) {
      tbody.innerHTML = `<tr><td colspan="7" style="color:var(--muted);">طرف‌حسابی یافت نشد.</td></tr>`;
      return;
    }

    tbody.innerHTML = list
      .map((item, idx) => {
        const cp = item.counterparty;
        if (item.attribution !== undefined) {
          state.labelCache.set(cp, item.attribution);
        }
        const chip = renderEntityChip(cp, item.attribution);
        return `
          <tr>
            <td>${idx + 1}</td>
            <td>
              <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;">
                <button type="button" class="link-btn" data-pivot-addr="${escapeHtml(cp)}">${escapeHtml(cp)}</button>
                ${chip}
              </div>
            </td>
            <td class="mono" style="color:var(--green);">${formatUsdt(item.received_from_raw, { compact: true })}</td>
            <td class="mono">${formatUsdt(item.sent_to_raw, { compact: true })}</td>
            <td class="mono" style="font-weight:700;">${formatUsdt(item.total_volume_raw, { compact: true })}</td>
            <td class="mono">${formatInt(item.event_count)}</td>
            <td>
              <button type="button" class="btn-ghost" style="padding:3px 8px;font-size:11px;" data-pivot-addr="${escapeHtml(cp)}">Trace</button>
            </td>
          </tr>
        `;
      })
      .join("");
  }

  function nodeColor(profile) {
    if (!profile) return "#475569";
    if (profile.is_root) return "#142039";
    const cat = String(profile.category || "").toLowerCase();
    if (["sanctioned", "tether_blacklist", "scam", "mixer"].includes(cat)) return "#d71920";
    if (profile.is_hub || ["exchange", "dex", "bridge"].includes(cat)) return "#006f53";
    return "#475569";
  }

  function renderFlowGraphSvg(graph) {
    state.lastGraphPayload = graph;
    const viewport = $("svg-viewport");
    viewport.innerHTML = "";
    state.viewTransform = { x: 0, y: 0, scale: 1 };
    viewport.setAttribute("transform", "translate(0,0) scale(1)");

    const nodes = graph.nodes || [];
    const edges = graph.edges || [];
    const profiles = graph.node_profiles || {};
    const root = graph.root;

    if (!nodes.length) return;

    // Compute signed hop layers relative to root: incoming -> negative, root -> 0, outgoing -> positive
    const layer = new Map();
    layer.set(root, 0);
    for (let step = 0; step < 4; step++) {
      for (const e of edges) {
        if (layer.has(e.to) && !layer.has(e.from)) {
          const l = layer.get(e.to);
          if (l <= 0) layer.set(e.from, l - 1);
        }
        if (layer.has(e.from) && !layer.has(e.to)) {
          const l = layer.get(e.from);
          if (l >= 0) layer.set(e.to, l + 1);
        }
      }
    }
    for (const n of nodes) {
      if (!layer.has(n)) layer.set(n, 1);
    }

    const columns = new Map();
    for (const n of nodes) {
      const col = layer.get(n);
      if (!columns.has(col)) columns.set(col, []);
      columns.get(col).push(n);
    }
    const sortedCols = [...columns.keys()].sort((a, b) => a - b);
    const width = 920;
    const height = 490;
    const colSpacing = sortedCols.length > 1 ? (width - 180) / (sortedCols.length - 1) : 0;

    const coords = new Map();
    sortedCols.forEach((colKey, cIdx) => {
      const colNodes = columns.get(colKey);
      const x = sortedCols.length === 1 ? width / 2 : 90 + cIdx * colSpacing;
      const yStep = height / (colNodes.length + 1);
      colNodes.forEach((nId, rIdx) => {
        coords.set(nId, { x, y: (rIdx + 1) * yStep });
      });
    });

    // Draw edges
    for (const e of edges) {
      const p1 = coords.get(e.from);
      const p2 = coords.get(e.to);
      if (!p1 || !p2) continue;
      const srcProf = profiles[e.from];
      const dstProf = profiles[e.to];
      const isIllicit =
        ["sanctioned", "tether_blacklist", "scam"].includes(srcProf?.category) ||
        ["sanctioned", "tether_blacklist", "scam"].includes(dstProf?.category);

      const dx = (p2.x - p1.x) * 0.45;
      const dPath = `M ${p1.x} ${p1.y} C ${p1.x + dx} ${p1.y}, ${p2.x - dx} ${p2.y}, ${p2.x} ${p2.y}`;
      const pathEl = document.createElementNS("http://www.w3.org/2000/svg", "path");
      pathEl.setAttribute("d", dPath);
      pathEl.setAttribute("fill", "none");
      pathEl.setAttribute("stroke", isIllicit ? "#d71920" : "#94a3b8");
      pathEl.setAttribute("stroke-width", isIllicit ? "2.4" : "1.7");
      pathEl.setAttribute("stroke-opacity", "0.78");
      pathEl.setAttribute("marker-end", isIllicit ? "url(#arrow-risk)" : "url(#arrow)");
      viewport.appendChild(pathEl);

      const midX = (p1.x + p2.x) / 2;
      const midY = (p1.y + p2.y) / 2 - 6;
      const lbl = document.createElementNS("http://www.w3.org/2000/svg", "text");
      lbl.setAttribute("x", String(midX));
      lbl.setAttribute("y", String(midY));
      lbl.setAttribute("text-anchor", "middle");
      lbl.setAttribute("font-size", "9.5");
      lbl.setAttribute("font-family", "Outfit, sans-serif");
      lbl.setAttribute("fill", isIllicit ? "#b91c1c" : "#475569");
      lbl.textContent = formatUsdt(e.total_raw_amount, { compact: true });
      viewport.appendChild(lbl);
    }

    // Draw nodes
    for (const nId of nodes) {
      const pt = coords.get(nId);
      const prof = profiles[nId] || { id: nId, address: nId };
      const fill = nodeColor(prof);
      const r = prof.is_root ? 18 : prof.kind === "entity" ? 16 : 13;

      const g = document.createElementNS("http://www.w3.org/2000/svg", "g");
      g.style.cursor = "pointer";
      g.addEventListener("click", () => selectGraphNode(nId));

      const circle = document.createElementNS("http://www.w3.org/2000/svg", "circle");
      circle.setAttribute("cx", String(pt.x));
      circle.setAttribute("cy", String(pt.y));
      circle.setAttribute("r", String(r));
      circle.setAttribute("fill", fill);
      circle.setAttribute("stroke", "#ffffff");
      circle.setAttribute("stroke-width", "2.5");
      g.appendChild(circle);

      const title = document.createElementNS("http://www.w3.org/2000/svg", "text");
      title.setAttribute("x", String(pt.x));
      title.setAttribute("y", String(pt.y + r + 13));
      title.setAttribute("text-anchor", "middle");
      title.setAttribute("font-size", "10.5");
      title.setAttribute("font-weight", prof.is_root || prof.display_name ? "700" : "500");
      title.setAttribute("font-family", "Outfit, Vazirmatn, sans-serif");
      title.setAttribute("fill", "#142039");
      const labelText = prof.display_name
        ? `${prof.display_name}${prof.is_hub ? " [HUB]" : ""}`
        : shortAddr(prof.address || nId);
      title.textContent = labelText;
      g.appendChild(title);

      viewport.appendChild(g);
    }

    selectGraphNode(root);
  }

  function selectGraphNode(nodeId) {
    state.selectedNodeId = nodeId;
    const graph = state.lastGraphPayload;
    if (!graph) return;
    const prof = (graph.node_profiles || {})[nodeId];
    if (!prof) return;

    const members = Array.isArray(prof.member_addresses) ? prof.member_addresses : [];
    const pivotAddr = prof.address || members[0] || null;

    $("inspector-content").innerHTML = `
      <div class="insp-kv"><span class="k">Node ID / Address</span><span class="v mono">${escapeHtml(prof.address || prof.id)}</span></div>
      <div class="insp-kv"><span class="k">Entity Attribution</span><span class="v">${escapeHtml(prof.display_name || "Unattributed")} (${escapeHtml(prof.category || "unknown")})</span></div>
      <div class="insp-kv"><span class="k">Role &amp; Hub Status</span><span class="v">${escapeHtml(prof.role || "unknown")} • ${prof.is_hub ? "Hub Cutoff Enabled" : "Pass-through"}</span></div>
      <div class="insp-kv"><span class="k">Risk Tier &amp; Base Score</span><span class="v">${escapeHtml(prof.risk_tier || "unknown")} (${prof.base_risk_score || 0}/100)</span></div>
      ${members.length > 1 ? `<div class="insp-kv"><span class="k">Cluster Member Addresses (${members.length})</span><span class="v mono" style="font-size:11px;">${members.map(escapeHtml).join("<br>")}</span></div>` : ""}
    `;

    const actions = $("inspector-actions");
    if (pivotAddr && pivotAddr !== state.currentAddress) {
      actions.classList.remove("hidden");
      $("btn-pivot-node").onclick = () => loadAddressInvestigation(pivotAddr);
    } else {
      actions.classList.add("hidden");
    }
  }

  async function loadFlowGraph() {
    const addr = state.currentAddress;
    const depth = Number($("g-depth").value || 2);
    const direction = $("g-direction").value;
    const stopHubs = $("g-stop-hubs").checked;
    const groupEntity = $("g-group-entity").checked;
    const minRaw = parseUsdtToRaw($("g-min-usdt").value);

    const qs = new URLSearchParams({
      depth: String(depth),
      direction,
      stop_at_hubs: String(stopHubs),
      group_by_entity: String(groupEntity),
      max_edges: "120",
    });
    if (minRaw !== null) qs.set("min_amount_raw", minRaw);

    const data = await apiGet(`/v1/psi/tron/usdt/address/${encodeURIComponent(addr)}/graph?${qs}`);
    renderFlowGraphSvg(data);
  }

  async function loadTransactionKyt(txId, { pushHistory = true } = {}) {
    showError("");
    state.mode = "tx";
    state.currentTxId = txId;

    $("address-view").classList.add("hidden");
    $("block-view")?.classList.add("hidden");
    $("tx-kyt-view").classList.remove("hidden");
    $("search-input").value = txId;
    $("tx-hash-display").textContent = txId;

    if (pushHistory) {
      const u = new URL(window.location.href);
      u.searchParams.set("tx", txId);
      u.searchParams.delete("address");
      window.history.replaceState({}, "", u.toString());
    }

    try {
      const res = await apiGet(`/v1/psi/tron/usdt/tx/${encodeURIComponent(txId)}/kyt`);
      const score = Number(res.risk_score || 0);
      const tier = String(res.risk_tier || "minimal").toLowerCase();
      const badge = $("tx-risk-badge");
      badge.className = `risk-tier-pill ${tier}`;
      badge.textContent = `${tier.toUpperCase()} • ${score}/100`;

      const inds = res.indicators || [];
      $("tx-indicators-list").innerHTML = inds.length
        ? inds.map((i) => `<li>${escapeHtml(i)}</li>`).join("")
        : `<li style="color:var(--green);">هیچ هشدار ریسکی در طرفین این تراکنش ثبت نشده است.</li>`;

      const legs = res.transfers || [];
      $("tx-legs-tbody").innerHTML = legs
        .map((leg) => {
          const fromChip = renderEntityChip(leg.from_address, leg.from_attribution);
          const toChip = renderEntityChip(leg.to_address, leg.to_attribution);
          return `
            <tr>
              <td class="mono">#${formatInt(leg.block_height)}</td>
              <td>
                <button type="button" class="link-btn" data-pivot-addr="${escapeHtml(leg.from_address)}">${escapeHtml(shortAddr(leg.from_address))}</button>
                ${fromChip}
              </td>
              <td>
                <button type="button" class="link-btn" data-pivot-addr="${escapeHtml(leg.to_address)}">${escapeHtml(shortAddr(leg.to_address))}</button>
                ${toChip}
              </td>
              <td class="mono" style="font-weight:700;">${formatUsdt(leg.raw_amount)}</td>
              <td>${escapeHtml(leg.transfer_kind)}</td>
              <td class="mono">${leg.leg_risk_score || 0}/100</td>
            </tr>
          `;
        })
        .join("");
    } catch (err) {
      showError(err.message || String(err));
    }
  }

  async function refreshActiveTab() {
    if (state.mode !== "address") return;
    if (state.activeTab === "transfers") {
      await loadTransfersPage(null, true);
    } else if (state.activeTab === "counterparties") {
      await loadCounterparties();
    } else if (state.activeTab === "graph") {
      await loadFlowGraph();
    }
  }

  function switchTab(tabName) {
    state.activeTab = tabName;
    document.querySelectorAll(".tab-btn").forEach((b) => {
      b.classList.toggle("active", b.getAttribute("data-tab") === tabName);
    });
    ["transfers", "counterparties", "graph"].forEach((t) => {
      $(`panel-${t}`).classList.toggle("hidden", t !== tabName);
    });
    refreshActiveTab().catch((err) => showError(err.message || String(err)));
  }

  async function handleUnifiedSearch(rawQuery) {
    const q = String(rawQuery || "").trim();
    if (!q) return;

    // 0. Block Height (digits)
    if (/^[0-9]{1,10}$/.test(q)) {
      showError("");
      $("address-view").classList.add("hidden");
      $("tx-kyt-view").classList.add("hidden");
      $("block-view").classList.remove("hidden");
      $("blk-height").textContent = `#${formatInt(q)}`;
      $("block-transfers-tbody").innerHTML = `<tr><td colspan="4" style="color:var(--muted);">در حال دریافت اطلاعات بلاک...</td></tr>`;
      try {
        const bres = await apiGet(`/v1/psi/block/${encodeURIComponent(q)}`);
        const info = bres.block || {};
        const txs = bres.transfers || [];
        $("blk-time").textContent = formatTs(info.timestamp_ms);
        $("blk-hash").textContent = info.block_hash || "Not indexed yet";
        $("blk-tx-count").textContent = `${formatInt(txs.length)} USDT transfers`;
        $("block-transfers-tbody").innerHTML = txs.length
          ? txs.map((t) => `<tr>
              <td><button type="button" class="link-btn" data-inspect-tx="${escapeHtml(t.tx_id)}">${escapeHtml(shortAddr(t.tx_id))}</button></td>
              <td><button type="button" class="link-btn" data-pivot-addr="${escapeHtml(t.from_address)}">${escapeHtml(shortAddr(t.from_address))}</button> ${renderEntityChip(t.from_address, t.from_attribution)}</td>
              <td><button type="button" class="link-btn" data-pivot-addr="${escapeHtml(t.to_address)}">${escapeHtml(shortAddr(t.to_address))}</button> ${renderEntityChip(t.to_address, t.to_attribution)}</td>
              <td class="mono">${formatUsdt(t.raw_amount)}</td>
            </tr>`).join("")
          : `<tr><td colspan="4" style="color:var(--muted);">انتقال تتری در این بلاک ثبت نشده یا هنوز ایندکس نشده است.</td></tr>`;
      } catch (err) {
        $("block-transfers-tbody").innerHTML = `<tr><td colspan="4" style="color:var(--red);">خطا: ${escapeHtml(err.message)}</td></tr>`;
      }
      return;
    }

    // 1. 64-char hex Transaction Hash
    if (/^(?:0x)?[0-9a-fA-F]{64}$/.test(q)) {
      await loadTransactionKyt(q);
      return;
    }

    // 2. TRON Base58 (T...) or 41-hex address
    if (/^T[1-9A-HJ-NP-Za-km-z]{33}$/.test(q) || /^(?:0x)?41[0-9a-fA-F]{40}$/.test(q)) {
      await loadAddressInvestigation(q);
      return;
    }

    // 3. Entity / Label search fallback -> open directory modal with results
    $("labels-modal").classList.add("open");
    $("lbl-search-q").value = q;
    await searchLabelsDirectory();
  }

  async function searchLabelsDirectory() {
    const q = $("lbl-search-q").value.trim();
    const cat = $("lbl-search-cat").value;
    const qs = new URLSearchParams({ limit: "50" });
    if (q) qs.set("q", q);
    if (cat) qs.set("category", cat);

    const tbody = $("labels-dir-tbody");
    tbody.innerHTML = `<tr><td colspan="5" style="color:var(--muted);">در حال جستجو...</td></tr>`;
    try {
      const data = await apiGet(`/v1/psi/labels?${qs}`);
      const items = data.items || [];
      if (!items.length) {
        tbody.innerHTML = `<tr><td colspan="5" style="color:var(--muted);">موردی یافت نشد. (برای افزودن آدرس جدید از بخش Admin زیر استفاده کنید)</td></tr>`;
        return;
      }
      tbody.innerHTML = items
        .map(
          (it) => `
          <tr>
            <td><strong>${escapeHtml(it.display_name || it.entity_slug)}</strong> <span class="ebadge ${escapeHtml(it.category)}">${escapeHtml(it.category)}</span></td>
            <td><button type="button" class="link-btn" data-modal-addr="${escapeHtml(it.address_canonical)}">${escapeHtml(it.address_canonical)}</button></td>
            <td>${escapeHtml(it.role)}</td>
            <td class="mono">${escapeHtml(it.winning_source_key)}</td>
            <td class="mono">${it.confidence}%</td>
          </tr>
        `
        )
        .join("");
    } catch (err) {
      tbody.innerHTML = `<tr><td colspan="5" style="color:var(--red);">${escapeHtml(err.message)}</td></tr>`;
    }
  }

  function downloadFile(filename, content, mime) {
    const blob = new Blob([content], { type: mime });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(url);
  }

  function setupSvgPanZoom() {
    const svg = $("flow-svg");
    const vp = $("svg-viewport");
    let dragging = false;
    let startX = 0;
    let startY = 0;

    svg.addEventListener("mousedown", (e) => {
      dragging = true;
      startX = e.clientX - state.viewTransform.x;
      startY = e.clientY - state.viewTransform.y;
    });
    window.addEventListener("mousemove", (e) => {
      if (!dragging) return;
      state.viewTransform.x = e.clientX - startX;
      state.viewTransform.y = e.clientY - startY;
      vp.setAttribute(
        "transform",
        `translate(${state.viewTransform.x},${state.viewTransform.y}) scale(${state.viewTransform.scale})`
      );
    });
    window.addEventListener("mouseup", () => {
      dragging = false;
    });
    svg.addEventListener(
      "wheel",
      (e) => {
        e.preventDefault();
        const factor = e.deltaY < 0 ? 1.12 : 0.89;
        state.viewTransform.scale = Math.max(0.4, Math.min(3.0, state.viewTransform.scale * factor));
        vp.setAttribute(
          "transform",
          `translate(${state.viewTransform.x},${state.viewTransform.y}) scale(${state.viewTransform.scale})`
        );
      },
      { passive: false }
    );
  }

  function bindEvents() {
    $("lang-select").addEventListener("change", (e) => applyLang(e.target.value));

    $("search-form").addEventListener("submit", (e) => {
      e.preventDefault();
      handleUnifiedSearch($("search-input").value);
    });

    document.querySelectorAll(".sample-chip").forEach((btn) => {
      btn.addEventListener("click", () => handleUnifiedSearch(btn.getAttribute("data-query")));
    });

    document.querySelectorAll(".tab-btn").forEach((btn) => {
      btn.addEventListener("click", () => switchTab(btn.getAttribute("data-tab")));
    });

    $("chk-live-balance").addEventListener("change", () =>
      loadAddressInvestigation(state.currentAddress, { pushHistory: false })
    );
    $("kya-depth-select").addEventListener("change", () =>
      loadAddressInvestigation(state.currentAddress, { pushHistory: false })
    );

    $("btn-apply-tx-filter").addEventListener("click", () =>
      loadTransfersPage(null, true).catch((err) => showError(err.message))
    );
    $("chk-hide-zero").addEventListener("change", () =>
      loadTransfersPage(null, true).catch((err) => showError(err.message))
    );
    $("btn-next-tx-page").addEventListener("click", () => {
      if (!state.txCursor) return;
      state.txPageNumber += 1;
      loadTransfersPage(state.txCursor, false).catch((err) => showError(err.message));
    });

    $("btn-reload-cp").addEventListener("click", () =>
      loadCounterparties().catch((err) => showError(err.message))
    );
    $("chk-cp-hide-zero").addEventListener("change", () =>
      loadCounterparties().catch((err) => showError(err.message))
    );

    $("btn-render-graph").addEventListener("click", () =>
      loadFlowGraph().catch((err) => showError(err.message))
    );
    $("g-stop-hubs").addEventListener("change", () =>
      loadFlowGraph().catch((err) => showError(err.message))
    );
    $("g-group-entity").addEventListener("change", () =>
      loadFlowGraph().catch((err) => showError(err.message))
    );

    $("btn-export-json").addEventListener("click", () => {
      if (!state.lastGraphPayload) return;
      downloadFile(
        `omega-psi-graph-${state.currentAddress}.json`,
        JSON.stringify(state.lastGraphPayload, null, 2),
        "application/json"
      );
    });

    $("btn-export-csv").addEventListener("click", () => {
      if (!state.lastGraphPayload) return;
      const rows = ["from,to,total_raw_amount,transfer_count"];
      for (const e of state.lastGraphPayload.edges || []) {
        rows.push(`${e.from},${e.to},${e.total_raw_amount},${e.transfer_count}`);
      }
      downloadFile(
        `omega-psi-graph-${state.currentAddress}.csv`,
        rows.join("\n"),
        "text/csv"
      );
    });

    // Delegated clicks for address pivots, tx KYT inspection & copy buttons
    document.body.addEventListener("click", (e) => {
      const target = e.target;
      if (!(target instanceof HTMLElement)) return;

      const pivot = target.getAttribute("data-pivot-addr");
      if (pivot) {
        loadAddressInvestigation(pivot);
        return;
      }
      const modalAddr = target.getAttribute("data-modal-addr");
      if (modalAddr) {
        $("labels-modal").classList.remove("open");
        loadAddressInvestigation(modalAddr);
        return;
      }
      const txInspect = target.getAttribute("data-inspect-tx");
      if (txInspect) {
        loadTransactionKyt(txInspect);
        return;
      }
      const copyTarget = target.getAttribute("data-copy-target");
      if (copyTarget) {
        const txt = $(copyTarget)?.textContent || "";
        if (txt && navigator.clipboard) {
          navigator.clipboard.writeText(txt).catch(() => {});
          const prev = target.textContent;
          target.textContent = "Copied!";
          setTimeout(() => {
            target.textContent = prev;
          }, 1200);
        }
      }
    });

    // Labels Modal
    $("btn-open-labels").addEventListener("click", () => {
      $("labels-modal").classList.add("open");
      searchLabelsDirectory();
    });
    $("btn-close-labels").addEventListener("click", () => {
      $("labels-modal").classList.remove("open");
    });
    $("btn-search-labels").addEventListener("click", searchLabelsDirectory);

    $("btn-submit-import").addEventListener("click", async () => {
      const outEl = $("admin-import-result");
      outEl.textContent = "در حال ارسال...";
      try {
        const token = $("admin-token-input").value.trim();
        const bodyObj = JSON.parse($("admin-json-payload").value);
        bodyObj.source_key = $("admin-source-key").value.trim() || "manual_analyst_seed";
        bodyObj.dry_run = $("admin-dry-run").checked;
        bodyObj.verify_onchain = $("admin-verify-ch").checked;

        const res = await fetch(`${API_BASE}/v1/psi/admin/labels/import`, {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: `Bearer ${token}`,
          },
          body: JSON.stringify(bodyObj),
        });
        const data = await res.json();
        outEl.textContent = JSON.stringify(data, null, 2);
        if (res.ok && !bodyObj.dry_run) {
          state.labelCache.clear();
          searchLabelsDirectory();
          loadGlobalStats();
        }
      } catch (err) {
        outEl.textContent = `Error: ${err.message || String(err)}`;
      }
    });
  }

  async function init() {
    applyLang("fa");
    bindEvents();
    setupSvgPanZoom();
    loadGlobalStats();

    const initTx = params.get("tx");
    const initAddr = params.get("address") || DEFAULT_ADDRESS;
    if (initTx) {
      await loadTransactionKyt(initTx, { pushHistory: false });
    } else {
      await loadAddressInvestigation(initAddr, { pushHistory: false });
    }
  }

  init();
})();
