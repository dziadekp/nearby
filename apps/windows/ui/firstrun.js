// First run: two short steps. Remembered in localStorage under "firstRunDone".
(function () {
  const screens = (globalThis.NearbyScreens = globalThis.NearbyScreens || {});

  screens.firstrun = function (container, ctx) {
    const el = ctx.el;
    function stepOne() {
      ctx.clear(container);
      container.appendChild(el('h2', 'Nearby sends files between your own computers. Nothing passes through the internet.'));
      const next = el('button', 'Continue');
      next.type = 'button';
      next.addEventListener('click', stepTwo);
      container.appendChild(next);
    }
    function stepTwo() {
      ctx.clear(container);
      container.appendChild(el('h2', 'Start Nearby when you log in?'));
      const label = el('label', null, 'check');
      const box = document.createElement('input');
      box.type = 'checkbox'; box.checked = true;
      label.appendChild(box);
      label.appendChild(document.createTextNode(' Start Nearby when you log in'));
      container.appendChild(label);
      const done = el('button', 'Done');
      done.type = 'button';
      const problem = el('p', '', 'banner'); problem.setAttribute('role', 'alert'); problem.hidden = true;
      const skip = el('button', 'Continue without automatic startup'); skip.hidden = true;
      function finish() { try { localStorage.setItem('firstRunDone', '1'); } catch (_) {} ctx.finish(); }
      skip.onclick = finish;
      done.addEventListener('click', async function () {
        if (done.disabled) return;
        done.disabled = true; box.disabled = true; problem.hidden = true; skip.hidden = true;
        try {
          await ctx.invoke('autostart_set', {on: box.checked});
          const enabled = await ctx.invoke('autostart_get');
          if (enabled !== box.checked) throw new Error('Automatic startup was not confirmed. Try again, or continue without it.');
          finish();
        } catch (error) {
          problem.textContent = ctx.words(error); problem.hidden = false; skip.hidden = false;
          done.textContent = 'Retry';
        } finally { done.disabled = false; box.disabled = false; }
      });
      container.appendChild(el('p', 'Nearby stays in the system tray. Closing its window does not quit the app.', 'muted'));
      container.appendChild(problem); container.appendChild(skip);
      container.appendChild(done);
    }
    stepOne();
  };
})();
