// The Nearby window. It only shows what the app tells it and never builds markup from data.
(function () {
  const S = globalThis.NearbyState;
  const T = window.__TAURI__;
  const invoke = T.core.invoke;
  const $ = function (id) { return document.getElementById(id); };

  const model = { peers: [], selected: null, rows: [], arrivals: [], texts: [], startError: '', pairing: 'none', candidates: [], chosenCandidate: null, pairBusy: false, pending: null, forgetting: null, busy: false, staged: [], cancelling: new Set(), cancelled: new Set() };
  let pollTimer = null;
  let activePage = 'send', screenCleanup = null, screenGeneration = 0, waitingGeneration = 0, eventRevision = 0;
  const transferListeners = new Set();
  function notifyTransfers() { transferListeners.forEach(fn => fn()); }


  function words(error) {
    if (typeof error === 'string') return error;
    return (error && error.message) ? String(error.message) : 'Something went wrong.';
  }

  function el(tag, text, className) {
    const node = document.createElement(tag);
    if (text !== undefined && text !== null) node.textContent = text;
    if (className) node.className = className;
    return node;
  }

  function clear(node) {
    while (node.firstChild) node.removeChild(node.firstChild);
  }

  function showError(message) {
    const box = $('error');
    const visibleMessage = message || model.startError || '';
    box.textContent = visibleMessage;
    box.hidden = !visibleMessage;
  }

  // Runs a command. A failure shows in the red banner and gives back undefined.
  async function call(name, args) {
    try {
      return await invoke(name, args);
    } catch (error) {
      showError(words(error));
      return undefined;
    }
  }

  function peerName(id) {
    const p = model.peers.find(function (x) { return x.id === id; });
    return p ? p.name : 'another computer';
  }

  // ---- computers ----
  function renderPeers() {
    const list = $('peers');
    clear(list);
    $('no-peers').hidden = model.peers.length > 0;
    model.peers.forEach(function (peer) {
      const li = el('li', null, 'pick' + (peer.id === model.selected ? ' selected' : ''));
      const select = el('button', peer.name, 'peer-select');
      select.type = 'button'; select.setAttribute('aria-pressed', String(peer.id === model.selected));
      select.addEventListener('click', function () { model.selected = peer.id; renderPeers(); renderSend();
        const selected = list.querySelector('[aria-pressed="true"]'); if (selected) selected.focus(); });
      li.appendChild(select);
      li.appendChild(el('div', peer.reachable ? 'Ready' : 'Not seen right now', peer.reachable ? 'ready' : 'away'));

      if (!peer.reachable) {
        const help = el('button', 'Check connection', 'quiet');
        help.type = 'button';
        help.addEventListener('click', function () { openScreen('diagnose', peer.id); });
        li.appendChild(help);
      }
      if (activePage !== 'devices') { list.appendChild(li); return; }
      if (model.forgetting === peer.id) {
        const box = el('div', null, 'confirm');
        box.appendChild(el('span', 'Forget ' + peer.name + "? You'll need to pair again."));
        const yes = el('button', 'Forget');
        yes.type = 'button';
        yes.addEventListener('click', async function (ev) {
          ev.stopPropagation();
          showError('');
          await call('forget', { id: peer.id });
          model.forgetting = null;
          loadPeers();
        });
        const keep = el('button', 'Keep');
        keep.type = 'button';
        keep.addEventListener('click', function (ev) { ev.stopPropagation(); model.forgetting = null; renderPeers(); });
        box.appendChild(yes);
        box.appendChild(keep);
        li.appendChild(box);
      } else {
        const forget = el('button', 'Forget…', 'danger');
        forget.type = 'button';
        forget.addEventListener('click', function (ev) { ev.stopPropagation(); model.forgetting = peer.id; renderPeers(); });
        li.appendChild(forget);
      }
      list.appendChild(li);
    });
  }

  async function loadPeers() {
    const peers = await call('peers');
    if (!peers) return;
    model.peers = peers;
    if (!peers.some(function (p) { return p.id === model.selected; })) model.selected = null;
    if (model.selected === null && peers.length === 1) model.selected = peers[0].id;
    renderPeers();
    renderSend();
    renderPending();
  }

  // ---- sending ----
  function renderSend() {
    const none = model.selected === null;
    const peer = model.peers.find(p => p.id === model.selected);
    // The line under the computers: what to do next, or what an offline computer means.
    const offline = peer && !peer.reachable;
    $('choose-first').hidden = !none && !offline;
    $('choose-first').textContent = offline ? peer.name + ' is offline. Sends wait here, start when it is back, and expire after 7 days.' : 'Choose a computer above first.';
    $('destination').textContent = peer ? 'To ' + peer.name + (peer.reachable ? ' · Ready' : ' · Offline: queued sends expire after 7 days') : 'Choose a destination';
    ['choose-files', 'choose-folder'].forEach(id => $(id).disabled = model.busy);
    $('send-text').disabled = none || model.busy || !$('text-box').value.trim();
    $('send-clipboard').disabled = none || model.busy;
    $('send-files').disabled = none || model.busy || model.staged.length === 0;
    $('send-files').textContent = model.busy ? 'Submitting…' : (peer && !peer.reachable ? 'Queue for ' : 'Send to ') + (peer ? peer.name : 'a computer');
    clear($('staged-files'));
    model.staged.forEach((path, index) => {
      const li = el('li'); li.appendChild(el('span', S.lastName(path)));
      const remove = el('button', 'Remove'); remove.disabled = model.busy;
      remove.setAttribute('aria-label', 'Remove ' + S.lastName(path));
      remove.onclick = () => { model.staged.splice(index, 1); renderSend(); };
      li.appendChild(remove); $('staged-files').appendChild(li);
    });
  }

  function addSentRow(sendId, label, peer) {
    model.rows = S.registerSend(model.rows, sendId, peerName(peer), label);
    renderTransfers(); notifyTransfers();
  }

  function stagePaths(paths) {
    if (!paths || model.busy) return;
    model.staged = [...new Set(model.staged.concat(paths))];
    navigate('send'); renderSend();
  }

  async function submit(command, payload, label, accepted) {
    if (model.busy || model.selected === null) return;
    const peer = model.selected;
    model.busy = true; renderSend(); showError('');
    try {
      const id = await call(command, Object.assign({to: peer}, payload));
      if (id) { addSentRow(id, label, peer); if (accepted) accepted(); if (label === 'Text') loadTexts(); }
    } finally { model.busy = false; renderSend(); }
  }

  async function sendPaths() {
    const paths = model.staged.slice();
    if (!paths.length) return;
    await submit('send_paths', {paths}, S.labelFor(paths), () => { model.staged = model.staged.filter(p => !paths.includes(p)); });
  }

  async function chooseFiles(directory) {
    if (model.busy) return;
    try {
      const picked = await T.dialog.open(directory ? {directory: true} : {multiple: true});
      if (picked) stagePaths(Array.isArray(picked) ? picked : [picked]);
    } catch (error) { showError(words(error)); }
  }

  async function sendTypedText() {
    const submitted = $('text-box').value;
    if (!submitted.trim()) return;
    await submit('send_text', {text: submitted}, 'Text', () => {
      if ($('text-box').value === submitted) $('text-box').value = '';
    });
  }

  async function sendCopied() { await submit('send_clipboard', {}, 'Text'); }

  // ---- Send To ----
  // Files chosen from the Windows Send To menu wait here until a computer is picked.
  function renderPending() {
    const panel = $('pending-panel');
    const pending = model.pending;
    panel.hidden = !pending;
    if (!pending) return;
    let label = pending.names[0] || 'these items';
    if (pending.count > 1) label = label + ' and ' + (pending.count - 1) + ' more';
    $('pending-title').textContent = 'Send ' + label + ' to which computer?';
    $('pending-none').hidden = model.peers.length > 0;
    const list = $('pending-choices');
    clear(list);
    model.peers.forEach(function (peer) {
      const button = el('button', peer.name);
      button.type = 'button';
      button.addEventListener('click', async function () {
        if (model.busy) return;
        model.busy = true; renderSend(); button.disabled = true; showError('');
        const id = await call('send_pending', { to: peer.id });
        model.busy = false; renderSend(); button.disabled = false;
        if (id) {
          model.rows = S.registerSend(model.rows, id, peer.name, label);
          model.pending = null;
          renderPending();
          renderTransfers();
        }
      });
      const li = el('li');
      li.appendChild(button);
      list.appendChild(li);
    });
  }

  async function loadPending() {
    const pending = await call('pending_send');
    model.pending = pending || null;
    renderPending();
  }

  async function cancelPending() {
    await call('clear_pending');
    model.pending = null;
    renderPending();
  }

  // ---- transfers ----
  function renderTransfers() {
    const list = $('transfers');
    clear(list);
    $('no-transfers').hidden = model.rows.length > 0;
    model.rows.forEach(function (row) {
      const li = el('li');
      li.appendChild(el('div', row.label, 'title'));
      if (row.peerName) li.appendChild(el('div', row.peerName, 'muted'));
      li.appendChild(el('div', S.rowWords(row), 'pill ' + row.state));
      if (row.state === 'sending' && row.total > 0) {
        const bar = document.createElement('progress');
        bar.max = row.total;
        bar.value = Math.min(row.done, row.total);
        li.appendChild(bar);
      }
      if (row.note) li.appendChild(el('div', row.note, 'muted'));
      if (['waiting', 'sending', 'blocked'].includes(row.state)) {
        const cancel = el('button', 'Cancel');
        cancel.type = 'button';
        cancel.disabled = model.cancelling.has(row.sendId);
        if (cancel.disabled) cancel.textContent = 'Cancelling…';
        cancel.addEventListener('click', () => cancelSend(row.sendId));
        li.appendChild(cancel);
      }
      list.appendChild(li);
    });
  }

  async function cancelSend(id) {
    if (model.cancelling.has(id)) return;
    model.cancelling.add(id); showError(''); renderTransfers();
    try {
      await invoke('cancel', {sendId:id});
      // A receipt racing cancellation is authoritative; retain that terminal result.
      model.cancelled.add(id);
      model.rows = model.rows.filter(r => r.sendId !== id || r.state === 'sent');
    } catch (error) { showError(words(error)); }
    finally { model.cancelling.delete(id); renderTransfers(); notifyTransfers(); }
  }

  async function loadWaiting() {
    const generation = ++waitingGeneration, revision = eventRevision;
    const items = await call('waiting');
    if (!items || generation !== waitingGeneration) return;
    if (revision !== eventRevision) { loadWaiting(); return; }
    model.rows = S.reconcileWaiting(model.rows, items.filter(item => !model.cancelled.has(item.id)), peerName);
    renderTransfers();
  }

  // ---- texts ----
  // Every text that went out or came in, so it can be read and copied after the clipboard moved on.
  function renderTexts() {
    const list = $('texts');
    clear(list);
    $('texts-panel').hidden = model.texts.length === 0 || activePage === 'devices';
    model.texts.forEach(function (t) {
      const li = el('li');
      const head = el('div', null, 'text-head');
      head.appendChild(el('span', (t.sent ? 'Sent to ' : 'From ') + t.computer, t.sent ? 'muted' : 'good'));
      head.appendChild(el('span', new Date(t.when * 1000).toLocaleTimeString([], {hour: 'numeric', minute: '2-digit'}), 'muted'));
      li.appendChild(head);
      li.appendChild(el('div', t.text, 'text-body'));
      const row = el('div', null, 'row');
      const copy = el('button', 'Copy'); copy.type = 'button';
      copy.setAttribute('aria-label', 'Copy text ' + (t.sent ? 'sent to ' : 'from ') + t.computer);
      copy.addEventListener('click', async function () {
        try { await invoke('copy_text', {textId: t.id}); copy.textContent = 'Copied'; setTimeout(function () { copy.textContent = 'Copy'; }, 1500); }
        catch (error) { showError(words(error)); }
      });
      const remove = el('button', 'Remove'); remove.type = 'button';
      remove.addEventListener('click', async function () { await call('remove_text', {textId: t.id}); loadTexts(); });
      row.appendChild(copy); row.appendChild(remove); li.appendChild(row);
      list.appendChild(li);
    });
  }

  async function loadTexts() {
    const items = await call('texts');
    if (!items) return;
    model.texts = items;
    renderTexts();
  }

  // ---- arrivals ----
  function renderArrivals() {
    const list = $('arrivals');
    clear(list);
    $('no-arrivals').hidden = model.arrivals.length > 0;
    model.arrivals.forEach(function (a) {
      const li = el('li');
      li.appendChild(el('div', 'From ' + a.computer + ': ' + a.body));
      if (a.can_show) {
        const show = el('button', 'Show in Folder');
        show.type = 'button';
        show.addEventListener('click', function () { call('show_in_folder', { arrivalId: a.id }); });
        li.appendChild(show);
      }
      list.appendChild(li);
    });
  }

  async function loadArrivals() {
    const items = await call('arrivals');
    if (!items) return;
    model.arrivals = items;
    renderArrivals();
  }

  // ---- pairing ----
  function pairError(message) {
    const box = $('pair-error');
    box.textContent = message || '';
    box.hidden = !message;
  }

  function setPairMode(mode) {
    model.pairing = mode;
    $('pair-choose').hidden = mode !== 'choose';
    $('pair-show-panel').hidden = mode !== 'show';
    $('pair-type-panel').hidden = mode !== 'type';
    if (mode === 'type') startPolling(); else stopPolling();
  }

  function openPair() {
    pairError('');
    $('main-view').hidden = true;
    $('pair-view').hidden = false;
    setPairMode('choose');
  }

  async function closePair() {
    if (model.pairing === 'show') await call('cancel_pairing');
    setPairMode('none');
    $('pair-view').hidden = true;
    $('main-view').hidden = false;
    loadPeers();
  }

  async function showCode() {
    pairError('');
    $('pair-code').textContent = 'Getting a code...';
    setPairMode('show');
    let code;
    try {
      code = await invoke('begin_pairing');
    } catch (error) {
      pairError(words(error));
      setPairMode('choose');
      return;
    }
    if (model.pairing === 'show') $('pair-code').textContent = code;
    showMyAddress($('pair-my-address'));
  }

  // "This computer's address" line; hidden when the app has no real address to give.
  async function showMyAddress(node) {
    node.hidden = true;
    try {
      const mine = await invoke('listen_addr');
      if (mine) { node.textContent = "This computer's address: " + mine; node.hidden = false; }
    } catch (error) { /* the hint is optional */ }
  }

  async function cancelShowing() {
    await call('cancel_pairing');
    setPairMode('choose');
  }

  function renderCandidates() {
    const focused = document.activeElement && document.activeElement.dataset.candidateId;
    const list = $('candidates');
    clear(list);
    $('no-candidates').hidden = model.candidates.length > 0;
    model.candidates.forEach(function (c) {
      const li = el('li', null, 'pick');
      const select = el('button', c.name); select.type = 'button';
      select.dataset.candidateId = c.id;
      select.setAttribute('aria-pressed', String(c.id === model.chosenCandidate));
      select.addEventListener('click', function () {
        model.chosenCandidate = c.id;
        $('pair-address').value = '';
        renderCandidates();
        updatePairButton();
        Array.from(list.querySelectorAll('button')).find(b => b.dataset.candidateId === c.id)?.focus();
      });
      li.appendChild(select); list.appendChild(li);
    });
    if (focused) Array.from(list.querySelectorAll('button')).find(b => b.dataset.candidateId === focused)?.focus();
  }

  async function pollCandidates() {
    try {
      model.candidates = await invoke('pairing_candidates');
      if (!model.candidates.some(c => c.id === model.chosenCandidate)) model.chosenCandidate = null;
      renderCandidates(); updatePairButton();
    } catch (error) {
      pairError(words(error));
    }
  }

  function startPolling() {
    stopPolling();
    pollCandidates();
    pollTimer = setInterval(pollCandidates, 2000);
  }

  function stopPolling() {
    if (pollTimer !== null) { clearInterval(pollTimer); pollTimer = null; }
  }

  function updatePairButton() {
    const address = $('pair-address').value.trim();
    const ready = $('pair-digits').value.length === 6 && (model.chosenCandidate !== null || address.length > 0);
    $('pair-go').disabled = model.pairBusy || !ready;
    $('pair-go').textContent = model.pairBusy ? 'Pairing...' : 'Pair';
    $('pair-type-back').disabled = model.pairBusy;
  }

  async function typeCodePair() {
    const address = $('pair-address').value.trim();
    const target = model.chosenCandidate !== null ? model.chosenCandidate : 'addr:' + address;
    model.pairBusy = true;
    pairError('');
    updatePairButton();
    try {
      await invoke('complete_pairing', { target: target, code: $('pair-digits').value });
      model.pairBusy = false;
      $('pair-digits').value = '';
      $('pair-address').value = '';
      model.chosenCandidate = null;
      setPairMode('choose');
      await closePair();
    } catch (error) {
      model.pairBusy = false;
      pairError('Pairing did not work: ' + words(error) + ' You can try again.');
      updatePairButton();
    }
  }

  // ---- other screens ----
  const ctx = {
    invoke: invoke, dialog: T.dialog, el: el, clear: clear, words: words, showError: showError,
    watchTransfers: function (fn) { transferListeners.add(fn); return () => transferListeners.delete(fn); },
    cancel: cancelSend,
    transfer: id => model.rows.find(row => row.sendId === id),
    replaced: (oldId, id, peer, label) => {
      model.cancelled.add(oldId);
      model.rows = model.rows.filter(row => row.sendId !== oldId);
      addSentRow(id, label, peer);
    },
    peers: function () { return model.peers; }, peerName: peerName, back: showMain, finish: finishFirstRun
  };

  function showOnly(id) {
    document.querySelector('.app-header').hidden = id === 'firstrun-view';
    ['main-view', 'pair-view', 'screen-view', 'firstrun-view'].forEach(function (v) { $(v).hidden = v !== id; });
  }

  function showMain() { navigate('send'); }

  function setNavigation(name) {
    document.querySelectorAll('nav button').forEach(b => {
      if (b.id === 'nav-' + name) b.setAttribute('aria-current', 'page'); else b.removeAttribute('aria-current');
    });
  }

  async function navigate(name) {
    if (model.pairing !== 'none') await closePair();
    if (screenCleanup) { screenCleanup(); screenCleanup = null; }
    ++screenGeneration; activePage = name; setNavigation(name); showError('');
    if (name === 'settings' || name === 'transfers') { openScreen(name === 'transfers' ? 'waiting' : 'settings'); return; }
    showOnly('main-view');
    $('send-area').hidden = name === 'devices';
    $('send-intro').hidden = name === 'devices';
    document.querySelector('#devices-panel h2').textContent = name === 'devices' ? 'Your computers' : 'Send to';
    $('transfers-panel').hidden = name === 'devices';
    $('arrivals-panel').hidden = name === 'devices';
    renderTexts();
    loadPeers(); loadWaiting();
  }

  async function openScreen(name, focusPeer) {
    if (screenCleanup) { screenCleanup(); screenCleanup = null; }
    const generation = ++screenGeneration;
    $('more-menu').hidden = true; showError(''); showOnly('screen-view');
    // Each navigation owns a container; late responses cannot overwrite a newer screen.
    const container = el('section'); clear($('screen-view')); $('screen-view').appendChild(container);
    container.appendChild(el('p', 'Loading…', 'muted'));
    const scoped = Object.assign({}, ctx, {showError: message => {if (generation === screenGeneration) { showError(message); const retry = el('button', 'Retry'); retry.onclick = () => openScreen(name); $('error').appendChild(retry); }},
      retry: () => openScreen(name, focusPeer), openScreen: openScreen, focusPeer: focusPeer || null});
    let cleanup = null;
    // A screen that breaks while loading says so instead of sitting on "Loading…" forever.
    try { cleanup = await NearbyScreens[name](container, scoped); }
    catch (error) { scoped.showError(words(error)); }
    if (generation !== screenGeneration) { if (cleanup) cleanup(); return; }
    screenCleanup = cleanup || null;
  }

  function finishFirstRun() { showMain(); }

  async function checkDisk() {
    try {
      if (await invoke('disk_encryption') === 'off') $('bitlocker').hidden = false;
    } catch (error) { /* unknown shows nothing */ }
  }

  // ---- events from the app ----
  function onEvent(event) {
    const e = event.payload;
    ++eventRevision;
    if (!e || typeof e.kind !== 'string') return;
    if (e.send_id && model.cancelled.has(e.send_id)) {
      if (e.kind !== 'sent') return;
      model.cancelled.delete(e.send_id);
    }
    switch (e.kind) {
      case 'peers_changed': loadPeers(); break;
      case 'pending_send': loadPending(); break;
      case 'items_received':
      case 'text_received': loadArrivals(); loadTexts(); break;
      case 'pairing_ended':
        if (model.pairing === 'show') {
          pairError('The code stopped working: ' + String(e.reason || 'it ended') + '.');
          setPairMode('choose');
        }
        break;
      case 'pairing_finished':
        loadPeers();
        if (model.pairing === 'show') closePair();
        break;
      default:
        model.rows = S.applyEvent(model.rows, e);
        renderTransfers(); notifyTransfers();
    }
  }

  async function start() {
    ['send','transfers','devices','settings'].forEach(name => $('nav-' + name).onclick = () => navigate(name));
    $('open-window').onclick = () => call('open_main_window');
    $('send-files').onclick = sendPaths;
    $('text-box').addEventListener('input', renderSend);
    $('pair-open').addEventListener('click', openPair);
    $('pair-back').addEventListener('click', closePair);
    $('pair-show').addEventListener('click', showCode);
    $('pair-type').addEventListener('click', function () { pairError(''); setPairMode('type'); updatePairButton(); });
    $('pair-show-cancel').addEventListener('click', cancelShowing);
    $('pair-type-back').addEventListener('click', function () { pairError(''); setPairMode('choose'); });
    $('pair-go').addEventListener('click', typeCodePair);
    $('pair-digits').addEventListener('input', function () {
      const box = $('pair-digits');
      box.value = box.value.replace(/[^0-9]/g, '').slice(0, 6);
      updatePairButton();
    });
    $('pair-address').addEventListener('input', function () {
      if ($('pair-address').value.length > 0) { model.chosenCandidate = null; renderCandidates(); }
      updatePairButton();
    });
    $('pending-cancel').addEventListener('click', cancelPending);
    $('choose-files').addEventListener('click', function () { chooseFiles(false); });
    $('choose-folder').addEventListener('click', function () { chooseFiles(true); });
    $('send-text').addEventListener('click', sendTypedText);
    $('send-clipboard').addEventListener('click', sendCopied);
    $('more-toggle').addEventListener('click', function () { $('more-menu').hidden = !$('more-menu').hidden; });
    ['settings', 'activity', 'waiting', 'diagnose'].forEach(function (name) {
      $('more-' + name).addEventListener('click', function () { openScreen(name); });
    });

    await T.event.listen('nearby://event', onEvent);
    try {
      await T.webview.getCurrentWebview().onDragDropEvent(function (event) {
        const p = event.payload;
        if (p.type === 'enter' || p.type === 'over') {
          document.body.classList.add('dragging');
          $('drop-hint').hidden = false;
        } else {
          document.body.classList.remove('dragging');
          $('drop-hint').hidden = true;
          if (p.type === 'drop') stagePaths(p.paths);
        }
      });
    } catch (error) {
      showError(words(error));
    }
    window.addEventListener('focus', function () { call('refresh_now'); });

    const failed = await call('start_error');
    if (failed) { model.startError = failed; showError(failed); }
    const startupNotice = await call('startup_notice');
    if (startupNotice && !failed) showError(startupNotice);
    const name = await call('this_computer');
    const version = await call('app_version');
    $('this-computer').textContent = 'This computer: ' + (name || '') + (version ? ' · Nearby ' + version : '');
    renderSend();
    await loadPeers();
    await loadPending();
    await loadWaiting();
    await loadArrivals();
    await loadTexts();
    let firstDone = false;
    try { firstDone = localStorage.getItem('firstRunDone') === '1'; } catch (error) { firstDone = true; }
    if (!firstDone) { showOnly('firstrun-view'); NearbyScreens.firstrun($('firstrun-view'), ctx); }
    checkDisk();
  }

  start();
})();
