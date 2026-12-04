(() => {
  const form = document.querySelector('#question');
  const input = document.querySelector('#message');
  const conversation = document.querySelector('#conversation');
  const announcement = document.querySelector('#announcement');
  const suggestions = document.querySelector('.suggestions');
  const submit = form.querySelector('button');
  const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');
  let previous = '';
  let pending = false;

  function atLatestMessage() {
    return conversation.scrollHeight - conversation.scrollTop - conversation.clientHeight < 48;
  }

  function showLatestMessage() {
    conversation.scrollTop = conversation.scrollHeight;
  }

  function createMessage(type) {
    const row = document.createElement('div');
    row.className = 'message-row ' + type;
    if (type === 'assistant') {
      const avatar = document.createElement('img');
      avatar.className = 'message-avatar';
      avatar.src = '/concierge.webp';
      avatar.width = 26;
      avatar.height = 26;
      avatar.alt = '';
      row.append(avatar);
    }
    const bubble = document.createElement('div');
    bubble.className = 'message';
    const paragraph = document.createElement('p');
    bubble.append(paragraph);
    row.append(bubble);
    return { row, bubble, paragraph };
  }

  function addLinks(bubble, links) {
    const list = document.createElement('ul');
    for (const result of links) {
      const url = new URL(result.url);
      if (!['https:', 'http:', 'mailto:', 'tel:'].includes(url.protocol)) continue;
      const entry = document.createElement('li');
      const anchor = document.createElement('a');
      anchor.href = url.href;
      anchor.textContent = result.label;
      anchor.target = '_blank';
      anchor.rel = 'noopener noreferrer';
      entry.append(anchor);
      list.append(entry);
    }
    if (list.childElementCount) bubble.append(list);
  }

  function appendMessage(text, type) {
    const message = createMessage(type);
    message.paragraph.textContent = text;
    conversation.append(message.row);
    showLatestMessage();
  }

  function showThinking() {
    const message = createMessage('assistant');
    message.row.classList.add('is-thinking');
    message.bubble.classList.add('thinking');
    message.row.setAttribute('aria-hidden', 'true');
    const dots = document.createElement('span');
    dots.className = 'thinking-dots';
    dots.append(document.createElement('span'), document.createElement('span'), document.createElement('span'));
    message.paragraph.textContent = 'Thinking…';
    message.bubble.prepend(dots);
    conversation.append(message.row);
    showLatestMessage();
    announcement.textContent = 'Thinking…';
    const timer = setTimeout(() => {
      message.paragraph.textContent = 'Still working on it…';
    }, 4500);
    return () => {
      clearTimeout(timer);
      message.row.remove();
    };
  }

  async function showReply(text, links) {
    const follow = atLatestMessage();
    const message = createMessage('assistant');
    message.row.setAttribute('aria-hidden', 'true');
    conversation.append(message.row);
    if (!reducedMotion.matches) {
      const words = text.match(/\s*\S+\s*/g) || [];
      const typed = document.createTextNode('');
      const arriving = document.createElement('span');
      arriving.className = 'arriving-word';
      const delay = Math.min(42, 2800 / Math.max(1, words.length));
      message.paragraph.append(typed, arriving);
      message.paragraph.classList.add('typing');
      if (follow) showLatestMessage();
      for (const word of words) {
        if (reducedMotion.matches) break;
        const keepFollowing = atLatestMessage();
        typed.appendData(arriving.textContent);
        arriving.textContent = word;
        if (typeof arriving.animate === 'function') {
          arriving.animate([{ opacity: .4 }, { opacity: 1 }], { duration: 120 });
        }
        if (keepFollowing) showLatestMessage();
        await new Promise(resolve => setTimeout(resolve, delay));
      }
    }
    const keepFollowing = atLatestMessage();
    message.paragraph.textContent = text;
    message.paragraph.classList.remove('typing');
    addLinks(message.bubble, links);
    message.row.removeAttribute('aria-hidden');
    announcement.textContent = text;
    if (keepFollowing) showLatestMessage();
  }

  appendMessage(document.querySelector('#welcome').content.textContent, 'assistant');

  async function send(question) {
    if (!question || pending) return;
    pending = true;
    submit.disabled = true;
    input.value = '';
    if (matchMedia('(pointer: coarse)').matches) input.blur();
    suggestions.hidden = true;
    appendMessage(question, 'visitor');
    const stopThinking = showThinking();
    const started = performance.now();
    try {
      const response = await fetch(location.pathname.replace(/\/$/, '') + '/chat', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ message: question, previous }),
        signal: AbortSignal.timeout(22000)
      });
      const result = await response.json();
      if (!response.ok) throw new Error(result.error);
      const remaining = 2400 - (performance.now() - started);
      if (!reducedMotion.matches && remaining > 0) {
        await new Promise(resolve => setTimeout(resolve, remaining));
      }
      stopThinking();
      await showReply(result.answer, result.links);
      previous = question;
    } catch (error) {
      stopThinking();
      const message = error.name === 'TimeoutError' || error.name === 'TypeError'
        ? 'I’m having trouble connecting right now. Give it another try in a moment.'
        : error.message || 'Something went wrong. Could you try that again?';
      appendMessage(message, 'assistant');
      announcement.textContent = message;
      if (!input.value) input.value = question;
    } finally {
      pending = false;
      submit.disabled = false;
    }
  }

  form.addEventListener('submit', event => {
    event.preventDefault();
    send(input.value.trim());
  });
  for (const button of suggestions.querySelectorAll('button')) {
    button.addEventListener('click', () => send(button.textContent));
    button.disabled = false;
  }
  input.disabled = false;
  submit.disabled = false;
})();
