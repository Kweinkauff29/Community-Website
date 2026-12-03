// The downloadable Worker serves one published page on a domain the customer controls.
export function renderPropertyDomainWorker(pageUrl) {
    return `const property = new URL(${JSON.stringify(pageUrl)});

export default {
  async fetch(request) {
    const url = new URL(request.url);
    const getPage = (request.method === 'GET' || request.method === 'HEAD') && url.pathname === '/';
    const postAction = request.method === 'POST' && /^\\/(view|share|inquiry)$/.test(url.pathname);
    if (!getPage && !postAction) return new Response('Not found', {status:404});

    const target = new URL(property);
    const headers = new Headers();
    let body;
    if (postAction) {
      if (request.headers.get('Origin') !== url.origin ||
          !/^application\\/json(?:;|$)/i.test(request.headers.get('Content-Type') || '')) {
        return new Response('Request rejected', {status:403});
      }
      const reader = request.body?.getReader();
      const chunks = [];
      let size = 0;
      if (!reader) return new Response('Missing request body', {status:400});
      while (true) {
        const {value, done} = await reader.read();
        if (done) break;
        size += value.byteLength;
        if (size > 16384) {
          await reader.cancel();
          return new Response('Request too large', {status:413});
        }
        chunks.push(value);
      }
      body = new Blob(chunks);
      target.pathname += url.pathname;
      headers.set('Origin', property.origin);
      headers.set('Content-Type', 'application/json');
    }

    const response = await fetch(target, {method:request.method, headers, body, redirect:'manual'});
    if (response.status >= 300 && response.status < 400) return new Response('Property temporarily unavailable', {status:502});
    const outgoing = new Headers(response.headers);
    outgoing.delete('Set-Cookie');
    return new Response(response.body, {status:response.status, headers:outgoing});
  }
};
`;
}
