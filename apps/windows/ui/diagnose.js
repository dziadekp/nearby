// "Why can't I see it?" The sentences come from the app; this only shows them.
(function () {
  const screens = (globalThis.NearbyScreens = globalThis.NearbyScreens || {});

  screens.diagnose = async function (container, ctx) {
    const el = ctx.el;
    ctx.clear(container);
    container.appendChild(el('h2', "Why can't I see it?"));

    const pickLabel = el('label', 'Check');
    pickLabel.htmlFor = 'diagnose-pick';
    const pick = document.createElement('select');
    pick.id = 'diagnose-pick';
    const only = document.createElement('option');
    only.value = ''; only.textContent = 'This computer only';
    pick.appendChild(only);
    ctx.peers().forEach(function (p) {
      const o = document.createElement('option');
      o.value = p.id; o.textContent = p.name;
      pick.appendChild(o);
    });
    // Opened from a computer's own "Check connection" button: start on that computer.
    if (ctx.focusPeer && ctx.peers().some(function (p) { return p.id === ctx.focusPeer; })) pick.value = ctx.focusPeer;
    container.appendChild(pickLabel);
    container.appendChild(pick);

    const row = el('div', null, 'row');
    const check = el('button', 'Check');
    check.type = 'button';
    const status = el('span', '', 'muted');
    row.appendChild(check);
    row.appendChild(status);
    container.appendChild(row);

    const result = el('div');
    container.appendChild(result);
    check.addEventListener('click', async function () {
      check.disabled = true; status.textContent = 'Checking...';
      ctx.clear(result);
      try {
        const f = await ctx.invoke('diagnose', { id: pick.value || null });
        result.appendChild(el('p', f.headline, 'title'));
        result.appendChild(el('p', f.message));
        if (f.fix) result.appendChild(el('p', f.fix, 'muted'));
        if (f.extra) result.appendChild(el('p', f.extra, 'muted'));
      } catch (error) { result.appendChild(el('p', ctx.words(error), 'banner')); }
      check.disabled = false; status.textContent = '';
    });

    container.appendChild(el('hr'));
    container.appendChild(el('h3', 'Type its address'));
    const needPick = el('p', 'Pick a computer above first.', 'muted');
    container.appendChild(needPick);
    const address = document.createElement('input');
    address.type = 'text'; address.placeholder = '192.168.1.20:47820';
    address.autocomplete = 'off'; address.spellcheck = false;
    container.appendChild(address);
    const use = el('button', 'Use this address');
    use.type = 'button';
    const said = el('p', '');
    said.hidden = true;
    function refresh() {
      needPick.hidden = pick.value !== '';
      use.disabled = pick.value === '' || address.value.trim() === '';
    }
    pick.addEventListener('change', refresh);
    address.addEventListener('input', refresh);
    use.addEventListener('click', async function () {
      said.hidden = false;
      try {
        said.textContent = await ctx.invoke('set_manual_address', { id: pick.value, addr: address.value });
        said.className = 'good';
      } catch (error) { said.textContent = ctx.words(error); said.className = 'warn'; }
    });
    refresh();
    container.appendChild(use);
    container.appendChild(said);

    const mine = await ctx.invoke('listen_addr').catch(function () { return null; });
    if (mine) container.appendChild(el('p', "This computer's address: " + mine, 'muted'));

    const back = el('button', 'Back');
    back.type = 'button';
    back.addEventListener('click', ctx.back);
    container.appendChild(back);
  };
})();
