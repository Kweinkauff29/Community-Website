import { answerQuestion } from './answers.js';
import { crawlStep, discoverSites } from './crawl.js';
import { loadAssistantSite } from './site.js';

const json = (data,status=200) => Response.json(data,{status,headers:{'Cache-Control':'no-store','X-Content-Type-Options':'nosniff'}});
const escape = value => String(value).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('"','&quot;');

export function assistantPage(site) {
    const name = escape(site.display_name || site.site_name);
    const allowed = new Set(site.domains.map(domain => 'https://' + domain));
    allowed.add(site.source_url);
    return new Response(`<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Website assistant | ${name}</title><link rel="stylesheet" href="/assistant.css"><script src="/chat.js" defer></script></head>
<body><main><header class="assistant-header">
<img class="header-avatar" src="/concierge.webp" width="44" height="44" alt="">
<div><span class="eyebrow">AI real estate assistant</span><h1>Chat with us</h1></div>
</header>
<div id="conversation" role="region" aria-label="Conversation" tabindex="0"></div>
<div id="announcement" class="sr-only" role="status"></div>
<template id="welcome">Hi there! I’m the AI assistant for ${name}. Looking for a home, trying to sign in, or just have a question? I’m happy to help.</template>
<div class="suggestions" aria-label="Suggested questions">
<button type="button" disabled>Find homes under $750k</button><button type="button" disabled>How do I sign in?</button><button type="button" disabled>How do I contact the team?</button>
</div>
<form id="question"><label for="message">Ask a question</label><div class="input">
<input id="message" disabled name="message" maxlength="600" required placeholder="Search homes or ask about this website" autocomplete="off"><button type="submit" disabled>Send</button></div></form>
<p class="note">AI can make mistakes. Please leave passwords and personal information out of your message.</p>
</main></body></html>`,{headers:{
        'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-store','Referrer-Policy':'no-referrer',
        'X-Robots-Tag':'noindex','X-Content-Type-Options':'nosniff',
        'Content-Security-Policy':`default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors ${[...allowed].join(' ')}`
    }});
}

export async function readMessage(req) {
    const reader = req.body?.getReader();
    if (!reader) return null;
    let size = 0, raw = '';
    const decoder = new TextDecoder();
    try {
        while (true) {
            const { value, done } = await reader.read();
            if (done) break;
            size += value.length;
            if (size > 3500) { await reader.cancel(); return null; }
            raw += decoder.decode(value,{stream:true});
        }
        const { message, previous } = JSON.parse(raw + decoder.decode());
        if (typeof message !== 'string' || !message.trim() || message.length > 600) return null;
        return { message:message.trim(),previous:typeof previous === 'string' ? previous.slice(0,300) : '' };
    } catch { return null; }
}

export default {
    async fetch(req,env) {
        const url = new URL(req.url);
        if (url.pathname === '/health') return json({service:'sneak-idx-assistant',modelConfigured:Boolean(env.AI)});
        const route = url.pathname.match(/^\/assistant\/([a-zA-Z0-9_-]{1,120})(\/chat)?\/?$/);
        if (!route) return env.ASSETS.fetch(req);
        try {
            if (route[2]) {
                if (req.method !== 'POST') return json({error:'Method not allowed.'},405);
                if (req.headers.get('Origin') !== url.origin) return json({error:'Request not authorized.'},403);
                const ip = req.headers.get('CF-Connecting-IP') || 'local';
                if (env.CHAT_LIMIT && !(await env.CHAT_LIMIT.limit({key:ip})).success) return json({error:'Please wait before asking another question.'},429);
                if (env.SITE_LIMIT && !(await env.SITE_LIMIT.limit({key:route[1]})).success) return json({error:'The assistant is busy. Try again shortly.'},429);
                const input = await readMessage(req);
                if (!input) return json({error:'Enter a question of 600 characters or fewer.'},400);
                const site = await loadAssistantSite(env.DB,route[1]);
                if (!site) return json({error:'This website assistant is unavailable.'},404);
                return json(await answerQuestion(env,site,input.message,input.previous));
            }
            if (req.method !== 'GET') return json({error:'Method not allowed.'},405);
            const site = await loadAssistantSite(env.DB,route[1]);
            return site ? assistantPage(site) : json({error:'This website assistant is unavailable.'},404);
        } catch (error) {
            console.error('Assistant request failed',error?.name);
            return json({error:'The website assistant is temporarily unavailable.'},503);
        }
    },
    async scheduled(_event,env) {
        await discoverSites(env.DB,env.ASSISTANT_AUTO_ENROLL_AFTER);
        const batch = await env.DB.prepare(`
            SELECT i.site_id FROM sneak_assistant_sites i
            JOIN sneak_sites s ON s.id=i.site_id
            JOIN sneak_accounts a ON a.id=s.account_id
            JOIN sneak_account_entitlements e ON e.account_id=a.id AND e.status='active'
            WHERE s.status='active' AND a.status='active' AND i.lease_until < ?
              AND (e.expires_at IS NULL OR julianday(e.expires_at)>=julianday('now'))
              AND (i.crawl_generation IS NOT NULL OR i.next_index_at<=?)
            ORDER BY i.next_index_at, i.site_id LIMIT 2
        `).bind(Date.now(),new Date().toISOString()).all();
        for (const row of batch.results) await crawlStep(env.DB,row.site_id);
    }
};
