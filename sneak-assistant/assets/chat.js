(() => {
  const form = document.querySelector('#question');
  const input = document.querySelector('#message');
  const conversation = document.querySelector('#conversation');
  const submit = form.querySelector('button');
  let previous = '';
  let questions = 0;
  let pending = false;
  function append(text, type, links = []) {
    const item = document.createElement('div');
    item.className = 'message ' + type;
    const paragraph = document.createElement('p');
    paragraph.textContent = text;
    item.append(paragraph);
    if (links.length) {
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
      item.append(list);
    }
    conversation.append(item);
    conversation.scrollTop = conversation.scrollHeight;
    return item;
  }
  append('I can help you find homes, answer questions about this website, or get you to your buyer account.', 'assistant');
  async function send(question) {
    if (!question || pending) return;
    pending = true;
    submit.disabled = true;
    input.value = '';
    append(question, 'visitor');
    const working = append('Looking that up…', 'assistant');
    try {
      const response = await fetch(location.pathname.replace(/\/$/,'') + '/chat',{
        method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({message:question,previous}),
        signal:AbortSignal.timeout(22000)
      });
      const result = await response.json();
      if (!response.ok) throw Error(result.error);
      working.remove();
      append(result.answer,'assistant',result.links);
      previous = question;
      questions++;
      if (questions === 1) document.querySelector('.suggestions').hidden = true;
    } catch (error) {
      working.remove();
      append(error.message || 'Please try again in a moment.', 'assistant');
      input.value = question;
    } finally {
      pending = false;
      submit.disabled = false;
      input.focus({preventScroll:true});
    }
  }
  form.addEventListener('submit',event => {
    event.preventDefault();
    send(input.value.trim());
  });
  for (const button of document.querySelectorAll('.suggestions button')) {
    button.addEventListener('click', () => send(button.textContent));
    button.disabled = false;
  }
  input.disabled = false;
  submit.disabled = false;
})();
