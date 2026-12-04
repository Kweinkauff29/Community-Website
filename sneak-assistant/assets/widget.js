(() => {
  const script = document.currentScript;
  const site = script?.dataset.site;
  if (!site || !/^[a-zA-Z0-9_-]{1,120}$/.test(site) || document.getElementById('sneak-website-assistant')) return;
  const host = document.createElement('div');
  host.id = 'sneak-website-assistant';
  const root = host.attachShadow({mode:'open'});
  const style = document.createElement('style');
  style.textContent = `
    :host{position:fixed;z-index:2147482000;bottom:max(18px,env(safe-area-inset-bottom));right:max(18px,env(safe-area-inset-right));font:15px/1.3 system-ui,sans-serif}
    button{border:0;color:#fff;background:#123c47;cursor:pointer;font:inherit;font-weight:650}
    button:focus-visible{outline:2px solid #058174;outline-offset:3px}
    .launch{display:block;margin-left:auto;border-radius:100px;padding:13px 17px;box-shadow:0 5px 24px #10292e40}
    section{margin:0 0 8px;width:min(390px,calc(100vw - 36px));height:min(610px,calc(100dvh - 92px));background:white;border:1px solid #d0dddd;border-radius:15px;overflow:hidden;box-shadow:0 9px 34px #122e3b35}
    header{display:flex;justify-content:flex-end;background:#123c47}header button{padding:5px 13px;font-size:1.2rem}
    iframe{width:100%;height:calc(100% - 37px);border:0;display:block}
  `;
  const panel = document.createElement('section');
  panel.hidden = true;
  panel.setAttribute('aria-label','Real estate website assistant');
  const bar = document.createElement('header');
  const close = document.createElement('button');
  close.type = 'button';
  close.textContent = '×';
  close.setAttribute('aria-label','Close assistant');
  bar.append(close);
  panel.append(bar);
  const launcher = document.createElement('button');
  launcher.type = 'button';
  launcher.className = 'launch';
  launcher.textContent = 'Ask a question';
  launcher.setAttribute('aria-expanded','false');
  function toggle(open) {
    if (open && !panel.querySelector('iframe')) {
      const frame = document.createElement('iframe');
      frame.src = new URL('/assistant/' + encodeURIComponent(site),script.src).href;
      frame.title = 'Real estate website assistant';
      panel.append(frame);
    }
    panel.hidden = !open;
    launcher.setAttribute('aria-expanded',String(open));
    launcher.textContent = open ? 'Hide assistant' : 'Ask a question';
    (open ? close : launcher).focus();
  }
  launcher.onclick = () => toggle(panel.hidden);
  close.onclick = () => toggle(false);
  root.addEventListener('keydown',event => { if (event.key === 'Escape' && !panel.hidden) toggle(false); });
  root.append(style,panel,launcher);
  document.body.append(host);
})();
