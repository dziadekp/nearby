(function () {
  const screens = (globalThis.NearbyScreens = globalThis.NearbyScreens || {});
  function words(state, name) {
    if (state === 'sending') return 'Sending…';
    if (state === 'blocked:missing') return 'Stopped: the file is gone';
    if (state === 'blocked:changed') return 'Stopped: the file changed';
    return 'Waiting for ' + name;
  }
  screens.waiting = async function (container, ctx) {
    let generation = 0, disposed = false, timer = null;
    const busy = new Set();
    async function draw() {
      const request = ++generation;
      let items;
      try { items = await ctx.invoke('waiting'); }
      catch (e) { if (!disposed && request === generation) { if (container.textContent === 'Loading…') { ctx.clear(container); container.appendChild(ctx.el('h2', 'Transfers')); } ctx.showError(ctx.words(e)); } return; }
      if (disposed || request !== generation) return;
      const focused = document.activeElement && document.activeElement.dataset.transferAction;
      ctx.clear(container);
      container.appendChild(ctx.el('h2', 'Transfers'));
      container.appendChild(ctx.el('p', 'Waiting sends expire after 7 days.', 'muted'));
      const history = ctx.el('button', 'View history'); history.onclick = () => ctx.openScreen('activity'); container.appendChild(history);
      items = items.filter(item => !['sent', 'expired'].includes(ctx.transfer(item.id)?.state));
      if (!items.length) container.appendChild(ctx.el('p', 'No transfers are waiting or in progress.', 'muted'));
      const list = ctx.el('ul', null, 'list');
      items.forEach(item => {
        const li = ctx.el('li');
        li.appendChild(ctx.el('div', item.names && item.names.length ? NearbyState.labelFor(item.names) : 'Earlier send', 'title'));
        const live = ctx.transfer(item.id);
        li.appendChild(ctx.el('div', live && live.state === 'sending' ? NearbyState.rowWords(live) : words(item.state, ctx.peerName(item.to))));
        if (live && live.state === 'sending' && live.total > 0) {
          const bar = ctx.el('progress'); bar.max = live.total; bar.value = Math.min(live.done, live.total); bar.setAttribute('aria-label', 'Transfer progress'); li.appendChild(bar);
        }
        if (item.total_bytes != null) li.appendChild(ctx.el('div', NearbyState.sizeWords(item.total_bytes) + ' · ' + NearbyState.countWords((item.names || []).length), 'muted'));
        if (item.expires) li.appendChild(ctx.el('div', 'Expires ' + new Date(item.expires * 1000).toLocaleString(), 'muted'));
        if (item.created) li.appendChild(ctx.el('div', 'Queued ' + new Date(item.created * 1000).toLocaleString(), 'muted'));
        const row = ctx.el('div', null, 'row');
        if (item.state.startsWith('blocked')) {
          const again = ctx.el('button', 'Send latest version'); again.disabled = busy.has(item.id);
          again.onclick = async () => {
            if (busy.has(item.id)) return; busy.add(item.id); again.disabled = true;
            try { const id = await ctx.invoke('resend_latest', {sendId:item.id}); ctx.replaced(item.id, id, item.to, (item.names || []).length ? NearbyState.labelFor(item.names) : 'Earlier send'); }
            catch (e) { ctx.showError(ctx.words(e)); }
            finally { busy.delete(item.id); draw(); }
          }; row.appendChild(again);
        }
        const cancel = ctx.el('button', busy.has(item.id) ? 'Cancelling…' : 'Cancel');
        cancel.dataset.transferAction = item.id; cancel.disabled = busy.has(item.id);
        cancel.onclick = async () => { if (busy.has(item.id)) return; busy.add(item.id); cancel.disabled = true; cancel.textContent = 'Cancelling…'; await ctx.cancel(item.id); busy.delete(item.id); draw(); };
        row.appendChild(cancel); li.appendChild(row); list.appendChild(li);
      });
      container.appendChild(list);
      if (focused) Array.from(container.querySelectorAll('button')).find(b => b.dataset.transferAction === focused)?.focus();
    }
    const unsubscribe = ctx.watchTransfers(() => {
      ++generation;
      if (timer === null) timer = setTimeout(() => { timer = null; draw(); }, 100);
    });
    await draw();
    return () => { disposed = true; ++generation; clearTimeout(timer); unsubscribe(); };
  };
})();
