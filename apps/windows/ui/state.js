// Pure logic for the Nearby window. No page and no Tauri in here, so Node can test it.
(function () {
  const MAX_ROWS = 20;
  const FINISHED = ['sent', 'failed', 'blocked', 'expired'];

  function lastName(path) {
    const parts = String(path).split(/[\\/]/).filter(function (p) { return p.length > 0; });
    return parts.length ? parts[parts.length - 1] : String(path);
  }

  function labelFor(paths) {
    if (!paths || paths.length === 0) return 'Nothing';
    const first = lastName(paths[0]);
    return paths.length === 1 ? first : first + ' and ' + (paths.length - 1) + ' more';
  }

  function newRow(sendId, peerName, label, state) {
    return { sendId: sendId, peerName: peerName || '', label: label, state: state, done: 0, total: 0, reason: '', note: '' };
  }

  function cap(rows) {
    return rows.slice(0, MAX_ROWS);
  }

  // Adds a row at the top, or replaces the row that has the same send id.
  function addRow(rows, row) {
    const rest = rows.filter(function (r) { return r.sendId !== row.sendId; });
    return cap([row].concat(rest));
  }

  // A command reply adds labels; it never resets progress/receipt already received.
  function registerSend(rows, sendId, peerName, label) {
    const found = rows.find(r => r.sendId === sendId);
    return addRow(rows, found ? Object.assign({}, found, {peerName, label}) : newRow(sendId, peerName, label, 'waiting'));
  }

  function reconcileWaiting(rows, items, nameOf) {
    const restored = rowsFromWaiting(items, nameOf);
    const byId = new Map(rows.map(r => [r.sendId, r]));
    restored.forEach(row => {
      const old = byId.get(row.sendId);
      if (!old) byId.set(row.sendId, row);
      else if (FINISHED.includes(old.state)) return;
      else byId.set(row.sendId, Object.assign({}, row, {
        state: old.state === 'sending' && row.state === 'sending' ? old.state : row.state,
        done: old.done, total: old.total || row.total,
        label: row.label === 'Earlier send' ? old.label : row.label
      }));
    });
    return cap(Array.from(byId.values()));
  }

  function waitingState(word) {
    if (word === 'sending') return { state: 'sending' };
    if (word === 'blocked:changed') return { state: 'blocked', reason: 'changed' };
    if (word === 'blocked:missing') return { state: 'blocked', reason: 'missing' };
    return { state: 'waiting' };
  }

  // Rows for what was waiting when the window opened. `nameOf` turns a computer id into its name.
  function rowsFromWaiting(items, nameOf) {
    let rows = [];
    items.slice().reverse().forEach(function (item) {
      const s = waitingState(item.state);
      const row = newRow(item.id, nameOf(item.to), item.names && item.names.length ? labelFor(item.names) : 'Earlier send', s.state);
      row.reason = s.reason || '';
      row.total = item.total_bytes || 0; row.created = item.created; row.expires = item.expires;
      rows = addRow(rows, row);
    });
    return rows;
  }

  function applyEvent(rows, event) {
    const kind = event && event.kind;
    const known = ['sent', 'failed', 'progress', 'blocked', 'expired', 'skipped'];
    if (known.indexOf(kind) === -1 || !event.send_id) return rows;
    const id = String(event.send_id);
    let next = rows.slice();
    let index = next.findIndex(function (r) { return r.sendId === id; });
    if (index === -1) {
      next = addRow(next, newRow(id, '', 'Earlier send', 'waiting'));
      index = 0;
    }
    const row = Object.assign({}, next[index]);
    const finished = FINISHED.indexOf(row.state) !== -1;
    if (kind === 'sent') {
      row.state = 'sent';
    } else if (kind === 'skipped') {
      row.note = 'Left out: ' + (event.paths || []).map(lastName).join(', ');
    } else if (kind === 'expired') {
      if (row.state !== 'sent') row.state = 'expired';
    } else if (!finished) {
      if (kind === 'progress') {
        row.state = 'sending';
        row.done = Number(event.done) || 0;
        row.total = Number(event.total) || 0;
      } else if (kind === 'failed') {
        row.state = 'failed';
        row.reason = String(event.reason || '');
      } else if (kind === 'blocked') {
        row.state = 'blocked';
        row.reason = String(event.reason || '');
      }
    }
    next[index] = row;
    return next;
  }

  // 48211 -> "47 KB". Sizes are shown in the units people know from File Explorer.
  function sizeWords(bytes) {
    const n = Number(bytes) || 0;
    if (n < 1024) return n + ' bytes';
    const units = ['KB', 'MB', 'GB', 'TB'];
    let value = n / 1024, unit = 0;
    while (value >= 1024 && unit < units.length - 1) { value /= 1024; unit++; }
    return (value >= 10 || unit === 0 ? Math.round(value) : Math.round(value * 10) / 10) + ' ' + units[unit];
  }

  function countWords(n) { return n === 1 ? '1 item' : n + ' items'; }

  function rowWords(row) {
    switch (row.state) {
      case 'sending':
        if (!row.total) return 'Sending...';
        if (row.done >= row.total) return 'Finishing...';
        return 'Sending ' + Math.floor((row.done / row.total) * 100) + '%';
      case 'waiting': return 'Waiting for ' + row.peerName;
      case 'sent': return 'Sent';
      case 'failed': return 'Failed: ' + row.reason;
      case 'blocked':
        return row.reason === 'missing' ? 'Stopped: the file is gone' : 'Stopped: the file changed';
      case 'expired': return 'Expired after 7 days. Your files are untouched.';
      default: return '';
    }
  }

  const api = {
    MAX_ROWS: MAX_ROWS, lastName: lastName, labelFor: labelFor, newRow: newRow, addRow: addRow,
    sizeWords: sizeWords, countWords: countWords, registerSend: registerSend, reconcileWaiting: reconcileWaiting, rowsFromWaiting: rowsFromWaiting, applyEvent: applyEvent, rowWords: rowWords
  };
  globalThis.NearbyState = api;
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
})();
