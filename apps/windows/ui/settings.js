// Settings screen. Renders into the container it is given; shows only what the app tells it.
(function () {
  const screens = (globalThis.NearbyScreens = globalThis.NearbyScreens || {});

  screens.settings = async function (container, ctx) {
    const el = ctx.el;
    ctx.clear(container);
    container.appendChild(el('h2', 'Settings'));
    const loaded = await ctx.invoke('settings').catch(function (e) { ctx.showError(ctx.words(e)); return null; });
    if (!loaded) { addBack(); return; }
    let folder = loaded.receive_folder;

    // Made first: the buttons below write into these the moment they are pressed.
    const problem = el('p', '', 'banner');
    problem.hidden = true; problem.setAttribute('role', 'alert');
    const saved = el('p', 'Saved.', 'good');
    saved.hidden = true;

    container.appendChild(el('h3', 'Receive folder'));
    const folderText = el('p', folder, 'path');
    container.appendChild(folderText);
    const change = el('button', 'Change...');
    change.type = 'button';
    change.addEventListener('click', async function () {
      try {
        const picked = await ctx.dialog.open({ directory: true });
        if (picked) { folder = Array.isArray(picked) ? picked[0] : picked; folderText.textContent = folder; saved.hidden = true; }
      } catch (error) { problem.textContent = ctx.words(error); problem.hidden = false; }
    });
    container.appendChild(change);
    container.appendChild(el('p', 'Files already received stay where they are.', 'muted'));

    const daysLabel = el('label', 'Keep the log for this many days');
    daysLabel.htmlFor = 'settings-days';
    const days = document.createElement('input');
    days.type = 'number'; days.id = 'settings-days'; days.min = '1'; days.max = '3650';
    days.value = String(loaded.log_retention_days);
    container.appendChild(daysLabel);
    container.appendChild(days);

    const loginRow = el('label', null, 'check');
    const login = document.createElement('input');
    login.type = 'checkbox';
    loginRow.appendChild(login);
    loginRow.appendChild(document.createTextNode(' Start Nearby when you log in'));
    container.appendChild(loginRow);
    let startupError = '';
    try { login.checked = await ctx.invoke('autostart_get'); } catch (error) { login.disabled = true; startupError = 'Automatic startup status is unavailable. ' + ctx.words(error); }
    login.addEventListener('change', async function () {
      const wanted = login.checked; login.disabled = true; problem.hidden = true;
      try {
        await ctx.invoke('autostart_set', {on: wanted});
        if (await ctx.invoke('autostart_get') !== wanted) throw new Error('Automatic startup was not confirmed. Try again.');
      } catch (error) {
        login.checked = !wanted; problem.textContent = ctx.words(error); problem.hidden = false;
      } finally { login.disabled = false; }
    });

    problem.hidden = !startupError; problem.textContent = startupError;
    container.appendChild(problem);
    container.appendChild(saved);

    const row = el('div', null, 'row');
    const save = el('button', 'Save');
    save.type = 'button';
    save.addEventListener('click', async function () {
      problem.hidden = true; saved.hidden = true;
      try {
        await ctx.invoke('set_settings', { receiveFolder: folder, logRetentionDays: Number(days.value) || 0 });
        saved.hidden = false;
      } catch (error) { problem.textContent = ctx.words(error); problem.hidden = false; }
    });
    row.appendChild(save);
    container.appendChild(row);
    addBack();

    function addBack() {
      const back = el('button', 'Back');
      back.type = 'button';
      back.addEventListener('click', ctx.back);
      container.appendChild(back);
    }
  };
})();
