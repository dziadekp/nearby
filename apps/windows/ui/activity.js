// Activity screen: the latest 100 entries from the log. Names and sizes only.
(function () {
  const screens = (globalThis.NearbyScreens = globalThis.NearbyScreens || {});

  const DIRECTION = { sent: 'Sent to', received: 'Received from', problem: 'Problem' };
  const RESULT = { done: 'Done', failed: 'Failed', stopped: 'Stopped' };

  function size(bytes) {
    const units = ['bytes', 'KB', 'MB', 'GB', 'TB'];
    let n = Number(bytes) || 0;
    let i = 0;
    while (n >= 1000 && i < units.length - 1) { n /= 1000; i += 1; }
    return (i === 0 ? String(n) : n.toFixed(n < 10 ? 1 : 0)) + ' ' + units[i];
  }

  screens.activity = async function (container, ctx) {
    const el = ctx.el;
    ctx.clear(container);
    container.appendChild(el('h2', 'Activity'));
    container.appendChild(el('p', 'The latest 100. Names and sizes only, never what was inside.', 'muted'));
    const rows = await ctx.invoke('activity', { limit: 100 }).catch(function (e) { ctx.showError(ctx.words(e)); return null; });
    if (rows && rows.length === 0) container.appendChild(el('p', 'Nothing yet.', 'muted'));
    const list = el('ul', null, 'list');
    (rows || []).forEach(function (r) {
      const li = el('li');
      li.appendChild(el('div', new Date(r.when * 1000).toLocaleString(), 'muted'));
      li.appendChild(el('div', (DIRECTION[r.direction] || '') + ' ' + r.computer, 'title'));
      if (r.items.length) li.appendChild(el('div', r.items.join(', ')));
      const tail = (r.direction === 'problem' ? '' : size(r.total_bytes) + '  ') + (RESULT[r.result] || '');
      li.appendChild(el('div', tail, r.result === 'done' ? 'good' : 'warn'));
      if (r.detail) li.appendChild(el('div', r.detail, 'muted'));
      list.appendChild(li);
    });
    container.appendChild(list);
    const back = el('button', 'Back');
    back.type = 'button';
    back.addEventListener('click', ctx.back);
    container.appendChild(back);
  };
})();
