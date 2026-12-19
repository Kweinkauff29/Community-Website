(() => {
  const script = document.currentScript;
  const site = script?.dataset.site;
  if (!site || !/^[a-zA-Z0-9_-]{1,120}$/.test(site) || document.getElementById('sneak-website-assistant')) return;
  const host = document.createElement('div');
  host.id = 'sneak-website-assistant';
  const root = host.attachShadow({ mode: 'open' });
  const style = document.createElement('style');
  style.textContent = `
    :host{position:fixed;z-index:2147482000;bottom:max(18px,env(safe-area-inset-bottom));right:max(18px,env(safe-area-inset-right));font:15px/1.3 system-ui,sans-serif}
    [hidden]{display:none!important}
    button{border:0;color:#fff;background:#123c47;cursor:pointer;font:inherit;font-weight:650}
    button:focus-visible{outline:2px solid #058174;outline-offset:3px}
    .launch{display:flex;align-items:center;gap:8px;margin-left:auto;border-radius:100px;padding:5px 15px 5px 5px;box-shadow:0 5px 24px #10292e40}
    .launch img{width:34px;height:34px;object-fit:cover;border-radius:50%;background:#d6efeb}
    section{position:relative;margin:0 0 8px;width:min(400px,calc(100vw - 36px));height:min(610px,calc(100dvh - 92px));background:white;border:1px solid #d0dddd;border-radius:16px;overflow:hidden;box-shadow:0 9px 34px #122e3b35}
    .panel-close{position:absolute;top:12px;right:10px;z-index:1;width:32px;height:32px;border-radius:8px;background:#ffffff18;font-size:1.2rem}.panel-close:focus-visible{outline-color:white}
    iframe{width:100%;height:100%;border:0;display:block}
    @media(max-width:600px){
      :host{bottom:max(12px,env(safe-area-inset-bottom));right:max(12px,env(safe-area-inset-right))}
      section{
        width:calc(100vw - max(12px,env(safe-area-inset-right)) - max(12px,env(safe-area-inset-left)));
        height:min(610px,calc(var(--assistant-visible-height,100dvh) - max(12px,env(safe-area-inset-bottom)) - max(12px,env(safe-area-inset-top))));
        margin:0
      }
      :host([data-open]){bottom:calc(var(--assistant-keyboard-inset,0px) + max(12px,env(safe-area-inset-bottom)))}
      :host([data-open]) .launch{display:none}
    }
    .nudge{position:absolute;right:0;bottom:calc(100% + 10px);display:flex;align-items:stretch;width:max-content;max-width:min(280px,calc(100vw - 36px));background:#fff;border:1px solid #c7ddda;border-radius:13px;box-shadow:0 5px 20px #10292e27}
    .nudge button{color:#123c47;background:transparent}
    .nudge-open{padding:10px 5px 10px 12px;text-align:left}
    .nudge-close{padding:0 9px;font-size:1.05rem}
    @media(prefers-reduced-motion:no-preference){.nudge{animation:nudge-in .22s ease-out}@keyframes nudge-in{from{opacity:0;transform:translateY(5px)}to{opacity:1;transform:translateY(0)}}}
  `;
  const panel = document.createElement('section');
  panel.id = 'assistant-panel';
  panel.hidden = true;
  panel.setAttribute('aria-label', 'Real estate website assistant');
  const close = document.createElement('button');
  close.type = 'button';
  close.className = 'panel-close';
  close.textContent = '×';
  close.setAttribute('aria-label', 'Close assistant');
  panel.append(close);
  const launcher = document.createElement('button');
  launcher.type = 'button';
  launcher.className = 'launch';
  launcher.setAttribute('aria-expanded', 'false');
  launcher.setAttribute('aria-controls', panel.id);
  const avatar = document.createElement('img');
  avatar.src = new URL('/concierge.webp', script.src).href;
  avatar.width = 34;
  avatar.height = 34;
  avatar.alt = '';
  const label = document.createElement('span');
  label.textContent = 'Ask a question';
  launcher.append(avatar, label);

  const nudge = document.createElement('div');
  nudge.className = 'nudge';
  nudge.hidden = true;
  const invitation = document.createElement('button');
  invitation.type = 'button';
  invitation.className = 'nudge-open';
  const invitations = ['Hey, have a question?', 'Need a hand finding a home?', 'Questions about a listing?'];
  invitation.textContent = invitations[Math.floor(Math.random() * invitations.length)];
  const dismiss = document.createElement('button');
  dismiss.type = 'button';
  dismiss.className = 'nudge-close';
  dismiss.textContent = '×';
  dismiss.setAttribute('aria-label', 'Dismiss chat invitation');
  nudge.append(invitation, dismiss);
  const promptKey = 'sneak-assistant-invitation:' + site;
  let promptTimer;
  let hideTimer;
  let viewportListeners;

  function updateVisibleViewport() {
    const viewport = window.visualViewport;
    if (!viewport) return;
    host.style.setProperty('--assistant-visible-height', viewport.height + 'px');
    host.style.setProperty('--assistant-keyboard-inset',
      Math.max(0, window.innerHeight - viewport.height - viewport.offsetTop) + 'px');
  }

  function consumeInvitation() {
    clearTimeout(promptTimer);
    clearTimeout(hideTimer);
    nudge.hidden = true;
    try { sessionStorage.setItem(promptKey, 'seen'); } catch { /* Storage is optional. */ }
  }

  function toggle(open) {
    if (open) consumeInvitation();
    if (open && !panel.querySelector('iframe')) {
      const frame = document.createElement('iframe');
      frame.src = new URL('/assistant/' + encodeURIComponent(site), script.src).href;
      frame.title = 'Real estate website assistant';
      panel.append(frame);
    }
    panel.hidden = !open;
    host.toggleAttribute('data-open', open);
    viewportListeners?.abort();
    if (open && window.visualViewport) {
      viewportListeners = new AbortController();
      const options = { passive: true, signal: viewportListeners.signal };
      window.visualViewport.addEventListener('resize', updateVisibleViewport, options);
      window.visualViewport.addEventListener('scroll', updateVisibleViewport, options);
      updateVisibleViewport();
    }
    launcher.setAttribute('aria-expanded', String(open));
    label.textContent = open ? 'Hide assistant' : 'Ask a question';
    (open ? close : launcher).focus();
  }

  launcher.addEventListener('click', () => toggle(panel.hidden));
  close.addEventListener('click', () => toggle(false));
  invitation.addEventListener('click', () => toggle(true));
  dismiss.addEventListener('click', () => {
    consumeInvitation();
    launcher.focus();
  });
  root.addEventListener('keydown', event => {
    if (event.key !== 'Escape') return;
    if (!panel.hidden) toggle(false);
    else if (!nudge.hidden) {
      consumeInvitation();
      launcher.focus();
    }
  });

  let alreadySeen = false;
  try { alreadySeen = sessionStorage.getItem(promptKey) === 'seen'; } catch { /* Storage is optional. */ }
  if (!alreadySeen) {
    promptTimer = setTimeout(() => {
      if (!host.isConnected || document.visibilityState === 'hidden') return;
      nudge.hidden = false;
      try { sessionStorage.setItem(promptKey, 'seen'); } catch { /* Storage is optional. */ }
      hideTimer = setTimeout(() => {
        if (!nudge.contains(root.activeElement) && !nudge.matches(':hover')) nudge.hidden = true;
      }, 10000);
    }, 6500 + Math.random() * 3500);
  }
  root.append(style, panel, launcher, nudge);
  document.body.append(host);
})();
