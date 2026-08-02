(() => {
  "use strict";

  const byID = (id) => document.getElementById(id);
  const ui = {
    version: byID("version"), fingerprint: byID("fingerprint"), mode: byID("mode"), fleet: byID("fleet"),
    capacity: byID("capacity-line"), reconciliation: byID("reconciliation-line"), timeline: byID("timeline"),
    waterfall: byID("waterfall"), waterfallMeta: byID("waterfall-meta"), status: byID("control-status"),
    drop: byID("drop-ack"), kill: byID("kill-pod"), replay: byID("replay"), skip: byID("skip"), returnHead: byID("return-head"),
    diffA: byID("diff-a"), diffB: byID("diff-b"), compare: byID("compare"), diff: byID("diff")
  };
  const bucketOrder = ["free", "reserved", "occupied", "held_for_reconnect", "draining"];
  const glyph = { free: "·", reserved: "R", occupied: "●", held_for_reconnect: "H", draining: "D" };
  let settings;
  let liveHead;
  let displayedHead;
  let records = [];
  let source;
  let dropPair;
  let dropPairGeneration = 0;
  let selectedSession;
  let waterfallGeneration = 0;
  let viewingHistorical = false;
  let historicalLoadActive = false;
  let historicalLoadGeneration = 0;
  let playbackActive = false;
  let mutationInFlight = false;
  let mutationRefreshPending = false;
  let mutationGeneration = 0;
  let mutationExpectation;
  let mutationHeadRefresh;
  let mutationRecoveryTimer;
  const mutationHeadTimeout = 2000;
  let playbackGeneration = 0;
  let autoplayTimer;
  let autoplayResolve;
  let journalRefresh;
  let journalRefreshQueued = false;
  let journalRefreshTimer;
  const journalPollInterval = 1500;

  const create = (tag, text, className) => {
    const node = document.createElement(tag);
    if (text !== undefined) node.textContent = text;
    if (className) node.className = className;
    return node;
  };
  const say = (text) => { ui.status.textContent = text; };
  const api = async (path, options) => {
    const response = await fetch(path, options);
    if (!response.ok) {
      const problem = await response.json().catch(() => ({}));
      const failure = new Error(problem.detail || `${response.status} ${response.statusText}`);
      failure.status = response.status;
      throw failure;
    }
    return response.json();
  };
  const isLiveMode = () => settings && settings.at === null && !settings.present;
  const isFrozenMode = () => settings && (settings.at !== null || settings.present);
  const mutationPending = () => mutationInFlight || Boolean(mutationHeadRefresh);
  const canMutate = () => isLiveMode() && !viewingHistorical && !historicalLoadActive && !playbackActive && !mutationPending() && Boolean(liveHead);
  const canRefreshLiveJournal = () => isLiveMode() && !viewingHistorical && !historicalLoadActive && !playbackActive;

  function disableAllControls() {
    [ui.drop, ui.kill, ui.replay, ui.skip, ui.returnHead, ui.compare, ui.diffA, ui.diffB].forEach((node) => { node.disabled = true; });
    ui.timeline.querySelectorAll("button.frame").forEach((node) => { node.disabled = true; });
  }

  function updateControls() {
    const mutable = canMutate();
    const canDrop = mutable && Boolean(dropPair);
    const canKill = mutable && Boolean(liveHead && (liveHead.pods || []).some((pod) => pod.name === "pod-0"));
    ui.drop.disabled = !canDrop;
    ui.kill.disabled = !canKill;
    ui.replay.disabled = isFrozenMode() || historicalLoadActive || playbackActive || mutationPending();
    ui.skip.disabled = !playbackActive;
    ui.returnHead.hidden = !viewingHistorical || isFrozenMode();
    ui.returnHead.disabled = !viewingHistorical || isFrozenMode() || historicalLoadActive || playbackActive || mutationPending();
    ui.diffA.disabled = isFrozenMode() || historicalLoadActive || playbackActive || mutationPending();
    ui.diffB.disabled = isFrozenMode() || historicalLoadActive || playbackActive || mutationPending();
    ui.compare.disabled = isFrozenMode() || historicalLoadActive || playbackActive || mutationPending() || !(ui.diffA.value && ui.diffB.value);
    ui.timeline.querySelectorAll("button.frame").forEach((node) => { node.disabled = isFrozenMode() || historicalLoadActive || playbackActive || mutationPending(); });
    if (canDrop) ui.drop.removeAttribute("title");
    else ui.drop.title = mutable ? "Requires the canonical dropped-ack incident metadata." : "Historical and presentation views are read-only.";
    if (canKill) ui.kill.removeAttribute("title");
    else ui.kill.title = mutable ? "A durable pod-0 is not available." : "Historical and presentation views are read-only.";
  }

  function parseSettings() {
    const allowed = new Set(["present", "autoplay", "at"]);
    const seen = new Set();
    const result = { present: false, autoplay: true, at: null };
    for (const [key, value] of new URLSearchParams(window.location.search)) {
      if (!allowed.has(key) || seen.has(key) || value === "") throw new Error("Invalid console configuration. Use present=1, autoplay=0|1, or at=<version> once each.");
      seen.add(key);
      if (key === "present" && value === "1") result.present = true;
      else if (key === "autoplay" && (value === "0" || value === "1")) result.autoplay = value === "1";
      else if (key === "at" && /^[0-9]+$/.test(value) && BigInt(value) <= 18446744073709551615n) result.at = value;
      else throw new Error("Invalid console configuration. Use present=1, autoplay=0|1, or at=<version> once each.");
    }
    return result;
  }

  function renderState(state, label) {
    displayedHead = state;
    ui.version.textContent = state.version || "—";
    ui.fingerprint.textContent = state.fingerprint || "—";
    ui.mode.textContent = label;
    const presentation = state.presentation || {};
    ui.capacity.textContent = presentation.capacity_line || "Server presentation is unavailable.";
    ui.reconciliation.textContent = presentation.reconciliation_line || "Server presentation is unavailable.";
    ui.fleet.replaceChildren();
    for (const pod of state.pods || []) {
      const row = create("article", undefined, "pod-row");
      const identity = create("div");
      identity.append(create("div", pod.name || `pod ${pod.id}`, "pod-name"), create("div", `fleet ${pod.fleet} / node ${pod.node}`, "pod-meta"));
      const seats = create("div", undefined, "seat-strip");
      const occupancy = pod.occupancy || {};
      let seatNumber = 0;
      for (const bucket of bucketOrder) {
        for (let count = 0; count < Number(occupancy[bucket] || 0); count += 1) {
          seatNumber += 1;
          const seat = create("span", `${seatNumber}${glyph[bucket]}`, `seat ${bucket}`);
          seat.setAttribute("aria-label", `seat ${seatNumber}: ${bucket.replaceAll("_", " ")}`);
          seats.append(seat);
        }
      }
      const flags = [];
      if (pod.cordoned) flags.push("CORDONED");
      if (pod.draining) flags.push("DRAINING PROCESS");
      flags.push(`EPOCH ${pod.epoch}`);
      row.append(identity, seats, create("div", flags.join(" / "), "flags"));
      ui.fleet.append(row);
    }
    updateControls();
  }

  function renderLiveState(state, label) {
    liveHead = state;
    viewingHistorical = false;
    renderState(state, label);
  }

  function renderHistoricalState(state, label) {
    viewingHistorical = true;
    renderState(state, label);
  }

  function recordLabel(record) {
    const command = record.submission.command;
    const meta = [record.metadata.beat, record.metadata.note].filter(Boolean).join(" — ");
    return `${command.kind}${command.session_name ? ` / ${command.session_name}` : ""}${meta ? ` / ${meta}` : ""}`;
  }

  function findDropPair() {
    const selectors = ["allocation-ack-lost", "allocation-retry-replayed"];
    const selected = selectors.map((beat) => records.filter((record) => record && record.metadata && record.metadata.beat === beat));
    if (selected.some((matches) => matches.length !== 1)) return null;
    const first = selected[0][0];
    const second = selected[1][0];
    const firstCommand = first.submission && first.submission.command;
    const secondCommand = second.submission && second.submission.command;
    const firstResult = first.result;
    const secondResult = second.result;
    if (!firstCommand || !secondCommand || !firstResult || !secondResult) return null;
    if (firstCommand.kind !== "allocate" || secondCommand.kind !== "allocate") return null;
    if (!firstResult.accepted || firstResult.replayed || !secondResult.accepted || !secondResult.replayed) return null;
    if (!firstCommand.session_name || firstCommand.session_name !== secondCommand.session_name) return null;
    if (!firstCommand.key || firstCommand.key !== secondCommand.key) return null;
    if (!/^[0-9]+$/.test(first.submission.sequence) || !/^[0-9]+$/.test(second.submission.sequence) || BigInt(first.submission.sequence) >= BigInt(second.submission.sequence)) return null;
    if (!/^[0-9]+$/.test(firstResult.version) || !/^[0-9]+$/.test(secondResult.version)) return null;
    return [first, second];
  }

  async function refreshDropPair() {
    const pair = findDropPair();
    const generation = ++dropPairGeneration;
    dropPair = undefined;
    updateControls();
    if (!pair || isFrozenMode() || historicalLoadActive || playbackActive) return;
    try {
      const snapshots = await Promise.all(pair.map((record) => api(`/api/v1/state?at=${encodeURIComponent(record.result.version)}`)));
      if (generation !== dropPairGeneration) return;
      if (snapshots.every((state, index) => state && state.version === pair[index].result.version)) dropPair = pair;
    } catch (_) {
      // The selector stays disabled until both immutable snapshots can be read.
    }
    if (generation === dropPairGeneration) updateControls();
  }

  async function selectTimelineRecord(record) {
    if (isFrozenMode() || historicalLoadActive || playbackActive || mutationPending()) return;
    const command = record.submission.command;
    let waterfall;
    if (command.kind === "allocate" && command.session_name) {
      const generation = reserveWaterfall(command.session_name);
      waterfall = loadWaterfall(command.session_name, generation);
    }
    const state = await loadHistorical(record.result.version, `FRAME ${record.submission.sequence}`);
    if (waterfall) await waterfall;
    return state;
  }

  async function renderTimeline() {
    ui.timeline.replaceChildren();
    ui.diffA.replaceChildren(create("option", "Choose a frame"));
    ui.diffB.replaceChildren(create("option", "Choose a frame"));
    for (const record of records) {
      const version = record.result.version;
      const frame = create("button", undefined, "frame");
      frame.type = "button";
      frame.append(create("span", `SEQ ${record.submission.sequence}`), create("span", recordLabel(record)), create("span", record.result.replayed ? "REPLAYED" : record.result.accepted ? "ACCEPTED" : "REJECTED", record.result.accepted ? "accepted" : "rejected"));
      frame.addEventListener("click", () => { selectTimelineRecord(record).catch((error) => { say(`Could not load retained version: ${error.message}`); }); });
      ui.timeline.append(frame);
      if (record.result.accepted) {
        for (const select of [ui.diffA, ui.diffB]) {
          const option = create("option", `v${version} / seq ${record.submission.sequence}`);
          option.value = version;
          select.append(option);
        }
      }
    }
    await refreshDropPair();
    if (!selectedSession) {
      const allocation = records.find((record) => record.submission.command.kind === "allocate" && record.submission.command.session_name);
      if (allocation) {
        const session = allocation.submission.command.session_name;
        const generation = reserveWaterfall(session);
        loadWaterfall(session, generation);
      }
    }
    updateControls();
  }

  function reserveWaterfall(session) {
    selectedSession = session;
    waterfallGeneration += 1;
    ui.waterfallMeta.textContent = `Loading allocation ${session}.`;
    ui.waterfall.replaceChildren();
    return waterfallGeneration;
  }

  async function loadWaterfall(session, generation) {
    try {
      const view = await api(`/api/v1/allocations/${encodeURIComponent(session)}`);
      if (generation !== waterfallGeneration || session !== selectedSession) return;
      ui.waterfallMeta.textContent = `${view.session} / version ${view.version} / ${view.fingerprint}`;
      ui.waterfall.replaceChildren();
      view.candidates.forEach((candidate, index) => {
        const row = create("tr");
        const rejection = candidate.rejection ? `${candidate.rejection.reason} (requested ${candidate.rejection.requested}, free ${candidate.rejection.free_seats})` : "—";
        [String(index + 1), `pod ${candidate.pod}`, String(candidate.remaining), String(candidate.node_fill), candidate.decided_by || "first", rejection].forEach((value) => row.append(create("td", value)));
        ui.waterfall.append(row);
      });
    } catch (error) {
      if (generation === waterfallGeneration && session === selectedSession) ui.waterfallMeta.textContent = `Allocation view unavailable: ${error.message}`;
    }
  }

  function stopJournalRefresh() {
    journalRefreshQueued = false;
    if (journalRefreshTimer) {
      window.clearTimeout(journalRefreshTimer);
      journalRefreshTimer = undefined;
    }
  }

  async function loadHistorical(version, label, generation) {
    const loadGeneration = ++historicalLoadGeneration;
    historicalLoadActive = true;
    updateControls();
    stopStream();
    stopJournalRefresh();
    let restoreLive = false;
    try {
      const state = await api(`/api/v1/state?at=${encodeURIComponent(version)}`);
      if (loadGeneration !== historicalLoadGeneration || (generation !== undefined && generation !== playbackGeneration)) return null;
      renderHistoricalState(state, label);
      say(`Showing retained version ${version}. Return to head to resume live controls.`);
      return state;
    } catch (error) {
      if (loadGeneration === historicalLoadGeneration && generation === undefined && liveHead) {
        renderLiveState(liveHead, "LIVE");
        restoreLive = true;
        say(`Could not load retained version: ${error.message}. Live view restored.`);
      } else {
        say(`Could not load retained version: ${error.message}`);
      }
      return null;
    } finally {
      if (loadGeneration === historicalLoadGeneration) {
        historicalLoadActive = false;
        updateControls();
        if (restoreLive) connectStream();
      }
    }
  }

  async function loadHead(label) {
    const state = await api("/api/v1/state");
    renderLiveState(state, label);
    return state;
  }

  function refreshJournal(readOnly) {
    if (!readOnly && !canRefreshLiveJournal()) return Promise.resolve(null);
    if (journalRefresh) {
      journalRefreshQueued = true;
      return journalRefresh;
    }
    journalRefresh = (async () => {
      try {
        const view = await api("/api/v1/journal");
        if (readOnly || canRefreshLiveJournal()) {
          records = view.records || [];
          await renderTimeline();
        }
        return view;
      } finally {
        journalRefresh = undefined;
        const refreshAgain = journalRefreshQueued;
        journalRefreshQueued = false;
        if (canRefreshLiveJournal()) scheduleJournalRefresh(refreshAgain ? 100 : journalPollInterval);
      }
    })();
    return journalRefresh;
  }

  function scheduleJournalRefresh(delay = journalPollInterval) {
    if (!canRefreshLiveJournal()) return;
    if (journalRefresh || journalRefreshTimer) {
      if (journalRefresh) journalRefreshQueued = true;
      return;
    }
    journalRefreshTimer = window.setTimeout(() => {
      journalRefreshTimer = undefined;
      refreshJournal(false).catch((error) => { say(`Timeline refresh failed: ${error.message}`); });
    }, delay);
  }

  function stopMutationRecovery() {
    if (mutationRecoveryTimer) {
      window.clearTimeout(mutationRecoveryTimer);
      mutationRecoveryTimer = undefined;
    }
    if (mutationHeadRefresh) {
      window.clearTimeout(mutationHeadRefresh.timeout);
      mutationHeadRefresh.controller.abort();
      mutationHeadRefresh = undefined;
    }
  }

  function counter(value) {
    try {
      return BigInt(String(value));
    } catch {
      return null;
    }
  }

  function mutationExpectationSatisfied(state, expectation, source) {
    if (!state || !expectation) return false;
    const version = counter(state.version);
    const beforeVersion = counter(expectation.beforeVersion);
    if (version === null || beforeVersion === null) return false;
    if (expectation.definiteClientRejection) return version > beforeVersion || (source === "head" && version >= beforeVersion);
    if (version <= beforeVersion) return false;
    const acknowledgedVersion = counter(expectation.acknowledgedVersion);
    if (expectation.acknowledged && acknowledgedVersion === null) return false;
    if (acknowledgedVersion !== null && version < acknowledgedVersion) return false;
    const pod = (state.pods || []).find((candidate) => candidate.name === "pod-0");
    const epoch = pod ? counter(pod.epoch) : null;
    const beforeEpoch = counter(expectation.beforeEpoch);
    return epoch !== null && beforeEpoch !== null && epoch > beforeEpoch;
  }

  function finishMutationRecovery(state, generation, source) {
    if (!mutationInFlight || !mutationRefreshPending || generation !== mutationGeneration || !mutationExpectationSatisfied(state, mutationExpectation, source)) return false;
    const expectation = mutationExpectation;
    const pod = (state.pods || []).find((candidate) => candidate.name === "pod-0");
    mutationGeneration += 1;
    stopMutationRecovery();
    mutationRefreshPending = false;
    mutationInFlight = false;
    mutationExpectation = undefined;
    renderLiveState(state, "LIVE");
    if (expectation.definiteClientRejection) say(`${expectation.outcome} A fresh authoritative ${source === "head" ? "HEAD" : source.toUpperCase()} confirms no mutation is awaiting reconciliation at version ${state.version}.`);
    else say(`${expectation.outcome} Authoritative ${source.toUpperCase()} proves pod-0 advanced from epoch ${expectation.beforeEpoch} to ${pod.epoch} at version ${state.version}.`);
    refreshJournal(false).catch((error) => { say(`Authoritative state is current; timeline refresh failed: ${error.message}`); });
    updateControls();
    return true;
  }

  function scheduleMutationRecovery(generation) {
    if (!mutationInFlight || !mutationRefreshPending || generation !== mutationGeneration || mutationRecoveryTimer) return;
    mutationRecoveryTimer = window.setTimeout(() => {
      mutationRecoveryTimer = undefined;
      reconcileMutationHead(generation);
    }, 1200);
  }

  function reconcileMutationHead(generation) {
    if (!mutationInFlight || !mutationRefreshPending || generation !== mutationGeneration) return Promise.resolve(false);
    if (mutationHeadRefresh && mutationHeadRefresh.generation === generation) return mutationHeadRefresh.promise;
    const refresh = { generation, controller: new AbortController(), promise: undefined, timeout: undefined };
    refresh.timeout = window.setTimeout(() => { refresh.controller.abort(); }, mutationHeadTimeout);
    mutationHeadRefresh = refresh;
    refresh.promise = (async () => {
      try {
        const state = await api("/api/v1/state", { signal: refresh.controller.signal });
        if (!mutationInFlight || generation !== mutationGeneration) return false;
        if (finishMutationRecovery(state, generation, "head")) return true;
        say(`${mutationExpectation.outcome} Fresh HEAD version ${state.version} does not yet prove the required version and pod-0 epoch advance; mutation controls remain locked while retrying.`);
        scheduleMutationRecovery(generation);
        return false;
      } catch (error) {
        if (!mutationInFlight || generation !== mutationGeneration) return false;
        say(`${mutationExpectation.outcome} Authoritative HEAD is temporarily unavailable (${error.message}); mutation controls remain locked while retrying.`);
        scheduleMutationRecovery(generation);
        return false;
      } finally {
        window.clearTimeout(refresh.timeout);
        if (mutationHeadRefresh === refresh) mutationHeadRefresh = undefined;
        updateControls();
      }
    })();
    return refresh.promise;
  }

  function stopStream() {
    if (source) {
      source.close();
      source = null;
    }
  }

  function connectStream() {
    if (!canRefreshLiveJournal()) return;
    stopStream();
    source = new EventSource("/api/v1/stream");
    source.addEventListener("state", (event) => {
      try {
        const state = JSON.parse(event.data);
        if (mutationInFlight && mutationRefreshPending) {
          const generation = mutationGeneration;
          if (finishMutationRecovery(state, generation, "state event")) return;
          if (!liveHead || state.version !== liveHead.version) renderLiveState(state, "LIVE / RECONCILING");
          say(`${mutationExpectation.outcome} This state event does not yet prove the required version and pod-0 epoch advance; mutation controls remain locked.`);
          return;
        }
        if (!liveHead || state.version !== liveHead.version) {
          renderLiveState(state, "LIVE");
          say("Live state updated from the server.");
        }
        // Rejected submissions can extend the journal without changing state.
        scheduleJournalRefresh();
      } catch {
        say("Live state event could not be read.");
      }
    });
    source.onerror = () => { ui.mode.textContent = "RECONNECTING"; };
    scheduleJournalRefresh();
  }

  async function restoreHead(successMessage) {
    const generation = ++historicalLoadGeneration;
    historicalLoadActive = true;
    viewingHistorical = true;
    stopStream();
    stopJournalRefresh();
    ui.mode.textContent = "RETURNING TO HEAD";
    say("Loading the current published head.");
    updateControls();
    try {
      const state = await api("/api/v1/state");
      if (generation !== historicalLoadGeneration) return false;
      historicalLoadActive = false;
      renderLiveState(state, "HEAD");
      connectStream();
      refreshJournal(false).catch((error) => { say(`Timeline refresh failed: ${error.message}`); });
      say(successMessage);
      return true;
    } catch (error) {
      if (generation === historicalLoadGeneration) {
        historicalLoadActive = false;
        viewingHistorical = true;
        ui.mode.textContent = "HISTORICAL";
        updateControls();
        say(`Could not return to head: ${error.message}. Historical view remains read-only; retry is available.`);
      }
      return false;
    }
  }

  async function returnToHead() {
    if (!isLiveMode() || historicalLoadActive || playbackActive || mutationPending() || !viewingHistorical) return;
    await restoreHead("Showing published head; live controls resumed.");
  }

  async function playback(pair) {
    if (playbackActive || !canMutate()) return;
    playbackActive = true;
    const generation = ++playbackGeneration;
    stopStream();
    stopJournalRefresh();
    ui.skip.hidden = false;
    updateControls();
    const versions = pair.map((record) => record.result.version);
    const retained = [];
    try {
      for (const version of versions) {
        if (generation !== playbackGeneration) return;
        const historical = await loadHistorical(version, "HISTORICAL PLAYBACK", generation);
        if (generation !== playbackGeneration) return;
        retained.push(historical);
        await new Promise((resolve) => {
          autoplayResolve = resolve;
          autoplayTimer = window.setTimeout(resolve, 900);
        });
      }
      if (generation === playbackGeneration) {
        const firstLine = retained[0] && retained[0].presentation && retained[0].presentation.capacity_line;
        const replayLine = retained[1] && retained[1].presentation && retained[1].presentation.capacity_line;
        const state = await api("/api/v1/state");
        if (generation !== playbackGeneration) return;
        renderLiveState(state, "HEAD");
        if (generation !== playbackGeneration) return;
        if (firstLine && replayLine && firstLine === replayLine) say(`Dropped-ack retry advanced from accepted version ${versions[0]} to replayed version ${versions[1]}; the server capacity line remained unchanged: zero additional seats.`);
        else say(`Dropped-ack retry advanced from accepted version ${versions[0]} to replayed version ${versions[1]}; server capacity lines differ, so no zero-seat claim is made.`);
      }
    } catch (error) {
      if (generation === playbackGeneration) say(`Historical playback could not return to HEAD: ${error.message}. The retained view remains read-only; use Return to head to retry.`);
    } finally {
      if (generation === playbackGeneration) {
        playbackActive = false;
        ui.skip.hidden = true;
        autoplayTimer = undefined;
        autoplayResolve = undefined;
        updateControls();
        if (!viewingHistorical) connectStream();
      }
    }
  }

  async function replay() {
    if (isFrozenMode() || playbackActive) return;
    try {
      const result = await api("/api/v1/replay", { method: "POST" });
      const verdict = result.matches ? "MATCHES" : "DIVERGED";
      say(`Replay ${verdict}: published ${result.fingerprint}, reconstructed ${result.replay_fingerprint}. Read-only comparison; state was not mutated.`);
    } catch (error) {
      say(`Replay failed: ${error.message}`);
    }
  }

  async function kill() {
    if (!canMutate()) return;
    const pod = (liveHead.pods || []).find((candidate) => candidate.name === "pod-0");
    if (!pod) return;
    const generation = ++mutationGeneration;
    mutationInFlight = true;
    mutationRefreshPending = false;
    mutationExpectation = {
      beforeVersion: liveHead.version,
      beforeEpoch: pod.epoch,
      acknowledged: false,
      acknowledgedVersion: null,
      definiteClientRejection: false,
      outcome: ""
    };
    updateControls();
    try {
      const body = JSON.stringify([{ at: liveHead.now, kind: "pod-crash", pod: "pod-0" }]);
      const response = await api("/api/v1/commands", { method: "POST", headers: { "Content-Type": "application/json" }, body });
      mutationExpectation.acknowledged = true;
      mutationExpectation.acknowledgedVersion = response.version;
      mutationExpectation.outcome = `The pod-0 crash command was acknowledged at version ${response.version}.`;
    } catch (error) {
      if (Number.isInteger(error.status) && error.status >= 400 && error.status < 500) {
        mutationExpectation.definiteClientRejection = true;
        mutationExpectation.outcome = `The server rejected the pod-0 crash request before application (${error.message}).`;
      } else {
        mutationExpectation.outcome = `The pod-0 crash acknowledgement was not received (${error.message}); the submission outcome is ambiguous.`;
      }
    }
    if (!mutationInFlight || generation !== mutationGeneration) return;
    mutationRefreshPending = true;
    say(`${mutationExpectation.outcome} Refreshing authoritative HEAD before mutation controls unlock.`);
    await reconcileMutationHead(generation);
  }

  async function compare() {
    if (isFrozenMode() || playbackActive) return;
    const a = ui.diffA.value;
    const b = ui.diffB.value;
    if (!a || !b) return;
    try {
      const [left, right] = await Promise.all([api(`/api/v1/state?at=${encodeURIComponent(a)}`), api(`/api/v1/state?at=${encodeURIComponent(b)}`)]);
      ui.diff.replaceChildren();
      const fields = [["VERSION", left.version, right.version], ["FINGERPRINT", left.fingerprint, right.fingerprint], ["PODS", String((left.pods || []).length), String((right.pods || []).length)], ["SESSIONS", String((left.sessions || []).length), String((right.sessions || []).length)], ["HOLDS", String((left.holds || []).length), String((right.holds || []).length)]];
      fields.forEach(([name, one, two]) => {
        const row = create("div", undefined, "diff-row");
        row.append(create("strong", name), create("span", one), create("span", two));
        ui.diff.append(row);
      });
    } catch (error) {
      say(`Comparison failed: ${error.message}`);
    }
  }

  function refreshCompare() {
    updateControls();
  }

  async function boot() {
    try {
      settings = parseSettings();
      if (settings.at !== null) {
        viewingHistorical = true;
        renderHistoricalState(await api(`/api/v1/state?at=${encodeURIComponent(settings.at)}`), "FROZEN VERSION");
      } else {
        await loadHead(settings.present ? "PRESENT" : "HEAD");
      }
      await refreshJournal(true);
      if (settings.at !== null) {
        stopStream();
        stopJournalRefresh();
        disableAllControls();
        say(`Frozen at version ${settings.at}.`);
        return;
      }
      if (settings.present) {
        stopStream();
        stopJournalRefresh();
        disableAllControls();
        say("Presentation mode is frozen for this page load.");
        return;
      }
      updateControls();
      connectStream();
      if (settings.autoplay && dropPair) {
        say("Starting historical dropped-ack playback.");
        playback(dropPair);
      } else {
        say(dropPair ? "Autoplay disabled; live state remains connected." : "Canonical dropped-ack incident metadata is not available; showing head state.");
      }
    } catch (error) {
      stopStream();
      stopJournalRefresh();
      disableAllControls();
      ui.mode.textContent = "CONFIGURATION ERROR";
      say(error.message);
    }
  }

  ui.drop.addEventListener("click", () => { if (dropPair) playback(dropPair); });
  ui.kill.addEventListener("click", kill);
  ui.replay.addEventListener("click", replay);
  ui.returnHead.addEventListener("click", returnToHead);
  ui.skip.addEventListener("click", async () => {
    if (!playbackActive) return;
    playbackGeneration += 1;
    playbackActive = false;
    if (autoplayTimer) window.clearTimeout(autoplayTimer);
    if (autoplayResolve) autoplayResolve();
    await restoreHead("Playback skipped; showing published head.");
    ui.skip.hidden = true;
    updateControls();
  });
  ui.diffA.addEventListener("change", refreshCompare);
  ui.diffB.addEventListener("change", refreshCompare);
  ui.compare.addEventListener("click", compare);
  boot();
})();
