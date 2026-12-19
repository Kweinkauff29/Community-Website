import { websiteEditor } from './website-editor.js';
import { sitePosts } from './posts.js';
import { publisherPage } from './publisher.js';
import { assistantManagement } from '../sneak-assistant/manage.js';
import { listingPagesApi } from '../sneak-shared/listing-pages.js';
import { renderPropertyPage } from '../sneak-shared/property-page.js';
/**
 * sneak-member/worker.js
 * 
 * Dedicated Cloudflare Worker for SNEAK Member Self-Service Portal,
 * Passwordless Magic Link Auth, and GrowthZone Billing Alignment.
 */

import { contactsApi, processOwnerNotifications } from '../sneak-shared/contacts.js';
import { handleInternalMail } from './mailer.js';
import { renderSignInConfirmation } from './sign-in.js';
import { renderMemberUI } from './ui.js';
import {
    requestPublicMagicLink,
    verifyAndConsumeMagicLink,
    verifyMemberSession,
    revokeMemberSession,
    getSessionTokenFromRequest,
    validateMemberCsrf,
    sha256Hex
} from './auth.js';
import {
    handleMemberOverview,
    handleListMemberDomains,
    handleAddMemberDomain,
    handleDeleteMemberDomain,
    handleGetMemberBranding,
    handleUpdateMemberBranding,
    handleGetMemberWidgets,
    handleUpdateMemberWidget,
    handleGetMemberEmbed,
    handleGetMemberLeads,
    handleGetMemberBilling,
    handleListMemberClients,
    handleGetMemberClientDetail,
    handleGetMemberClientActivity
} from './api.js';

export const SNEAK_MEMBER_BUILD = '2026.09.01.7.4b2';

const SECURITY_HEADERS = {
    'Content-Security-Policy': "default-src 'self'; script-src 'self' 'unsafe-inline' https://fonts.googleapis.com; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; font-src https://fonts.gstatic.com; connect-src 'self'; frame-ancestors 'none';",
    'X-Frame-Options': 'DENY',
    'X-Content-Type-Options': 'nosniff',
    'Referrer-Policy': 'strict-origin-when-cross-origin',
    'Permissions-Policy': 'accelerometer=(), camera=(), geolocation=(), gyroscope=(), magnetometer=(), microphone=(), payment=(), usb=()'
};

function json(data, status = 200, headers = {}) {
    return new Response(JSON.stringify(data), {
        status,
        headers: {
            'Content-Type': 'application/json',
            'Cache-Control': 'no-store',
            ...SECURITY_HEADERS,
            ...headers
        }
    });
}

function error(message, status = 400, code = 'BadRequest') {
    return json({ error: code, message }, status);
}

export default {
    async fetch(request, env, ctx) {
        const url = new URL(request.url);
        const path = url.pathname;
        const method = request.method.toUpperCase();
        if (env.SNEAK_PUBLISH_SITE && method === 'GET') {
            if (path === '/publish') return new Response(publisherPage(env.SNEAK_ENV === 'production'), {
                headers: {
                    ...SECURITY_HEADERS, 'Content-Type':'text/html;charset=utf-8', 'Cache-Control':'no-store', 'X-Robots-Tag':'noindex'
                }
            });
            if (path === '/published-posts') return sitePosts(request,env);
        }

        if (path === '/internal/email' && method === 'POST') return handleInternalMail(request,env);

        // 1. Health Check
        if (path === '/health' || (path === '/' && request.headers.get('Accept') === 'application/json')) {
            return json({
                status: 'healthy',
                worker: env?.SNEAK_SERVICE_NAME || (env?.SNEAK_ENV === 'production' ? 'sneak-idx-member' : 'sneak-idx-member-staging'),
                build: SNEAK_MEMBER_BUILD,
                emailProviderConfigured: Boolean(
                    (env?.MAILJET_API_KEY || env?.MJ_API_KEY)
                    && (env?.MAILJET_SECRET_KEY || env?.MJ_API_SECRET)
                ),
                timestamp: new Date().toISOString()
            });
        }

        // 2. Passwordless Magic Link Request (POST /api/member/auth/magic-link)
        if (path === '/api/member/auth/magic-link' && method === 'POST') {
            if (!validateMemberCsrf(request)) {
                return error('CSRF verification failed', 403, 'Forbidden');
            }

            try {
                const body = await request.json();
                const clientIp = request.headers.get('CF-Connecting-IP') || '127.0.0.1';
                const ipHash = await sha256Hex(clientIp);
                const result = await requestPublicMagicLink(env.DB, body?.email, ipHash, env);
                return json(result, result.success === false ? (result.rateLimited ? 429 : 503) : 200);
            } catch (err) {
                return error('Malformed request', 400);
            }
        }

        // GET is a safe landing page. Only a deliberate same-origin POST consumes a link.
        if (path === '/api/member/auth/verify' && method === 'GET') {
            return renderSignInConfirmation(url.searchParams.get('token'));
        }
        if (path === '/api/member/auth/verify' && method === 'POST') {
            if (!validateMemberCsrf(request)) return error('CSRF verification failed',403,'Forbidden');
            const wantsJson=(request.headers.get('Accept')||'').includes('application/json');
            let token;
            try {
                token=(request.headers.get('Content-Type')||'').includes('application/json')
                    ? (await request.json())?.token : (await request.formData()).get('token');
            } catch { return wantsJson?error('Invalid verification request',400):renderSignInConfirmation(null,true); }
            const result=await verifyAndConsumeMagicLink(env.DB,token);
            if(!result) return wantsJson?error('Invalid, expired, or already used magic link.',401,'InvalidToken'):renderSignInConfirmation(null,true);
            const cookie=`__Host-sneak_member_session=${encodeURIComponent(result.sessionToken)}; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age=604800`;
            if(wantsJson)return json({success:true,message:'Authenticated successfully',user:result.user},200,{'Set-Cookie':cookie});
            const destination = result.user.role === 'publisher' ? '/publish' : '/';
            return new Response(null,{status:303,headers:{...SECURITY_HEADERS,'Referrer-Policy':'no-referrer','Location':destination,'Cache-Control':'no-store','Set-Cookie':cookie}});
        }

        // 4. Member Logout (POST /api/member/auth/logout)
        if (path === '/api/member/auth/logout' && method === 'POST') {
            if (!validateMemberCsrf(request)) {
                return error('CSRF verification failed', 403, 'Forbidden');
            }

            const rawToken = getSessionTokenFromRequest(request);
            if (rawToken && env.DB) {
                await revokeMemberSession(env.DB, rawToken);
            }

            const cookie = `__Host-sneak_member_session=; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age=0`;
            return json({ success: true, message: 'Logged out' }, 200, { 'Set-Cookie': cookie });
        }

        // 5. Member Portal UI (GET /)
        if (path === '/' || path === '/index.html' || path === '/domains' || path === '/branding' || path === '/billing') {
            return new Response(renderMemberUI(), {
                headers: {
                    'Content-Type': 'text/html; charset=UTF-8',
                    'Cache-Control': 'no-store',
                    ...SECURITY_HEADERS
                }
            });
        }

        // 6. Protected Member API Routes (/api/member/*)
        if (path.startsWith('/api/member/')) {
            // Member Session Verification
            const rawToken = getSessionTokenFromRequest(request);
            if (!rawToken) {
                return error('Authentication required. Please sign in.', 401, 'Unauthorized');
            }

            const memberContext = await verifyMemberSession(env.DB, rawToken);
            if (!memberContext) {
                return error('Invalid or expired member session.', 401, 'Unauthorized');
            }

            // Same-Origin CSRF Check for Mutations
            if (!validateMemberCsrf(request)) {
                return error('CSRF verification failed', 403, 'Forbidden');
            }

            if (env.SNEAK_PUBLISH_SITE && path === '/api/member/posts') return sitePosts(request,env,memberContext);
            if (memberContext.member_role === 'publisher') return error('Publishing access only',403);
            if (path === '/api/member/assistant' && ['GET','POST'].includes(method)) {
                return assistantManagement(request,env,memberContext.account_id,['owner','admin'].includes(memberContext.member_role));
            }

            if (path === '/api/member/contacts' && ['GET','PUT'].includes(method)) return contactsApi(env.DB,memberContext.account_id,request,['owner','admin'].includes(memberContext.member_role));

            if (path === '/api/member/listing-pages' && ['GET','POST','PUT'].includes(method)) {
                return listingPagesApi(request, env, memberContext, renderPropertyPage);
            }

            // Route protected requests
            if (path === '/api/member/overview' && method === 'GET') {
                return handleMemberOverview(env.DB, memberContext, env);
            }

            if (path === '/api/member/domains' && method === 'GET') {
                return handleListMemberDomains(env.DB, memberContext);
            }

            if (path === '/api/member/domains' && method === 'POST') {
                const body = await request.json();
                return handleAddMemberDomain(env.DB, memberContext, body);
            }

            const domMatch = path.match(/^\/api\/member\/domains\/([^/]+)$/);
            if (domMatch && method === 'DELETE') {
                return handleDeleteMemberDomain(env.DB, memberContext, domMatch[1]);
            }

            if (path === '/api/member/branding' && method === 'GET') {
                return handleGetMemberBranding(env.DB, memberContext);
            }

            if (path === '/api/member/branding' && method === 'PUT') {
                const body = await request.json();
                return handleUpdateMemberBranding(env.DB, memberContext, body);
            }

            if (path === '/api/member/widgets' && method === 'GET') {
                return handleGetMemberWidgets(env.DB, memberContext);
            }

            const widMatch = path.match(/^\/api\/member\/widgets\/([^/]+)$/);
            if (widMatch && method === 'PUT') {
                const body = await request.json();
                return handleUpdateMemberWidget(env.DB, memberContext, widMatch[1], body);
            }

            if (path === '/api/member/embed' && method === 'GET') {
                return handleGetMemberEmbed(env.DB, memberContext, env);
            }

            if (path === '/api/member/leads' && method === 'GET') {
                return handleGetMemberLeads(env.DB, memberContext);
            }

            // Clients & Authenticated Buyer Activity (Phase 7.3C2B)
            if (path === '/api/member/clients' && method === 'GET') {
                return handleListMemberClients(env.DB, memberContext, url);
            }

            const clientActMatch = path.match(/^\/api\/member\/clients\/([^/]+)\/activity$/);
            if (clientActMatch && method === 'GET') {
                return handleGetMemberClientActivity(env.DB, memberContext, clientActMatch[1], url);
            }

            const clientMatch = path.match(/^\/api\/member\/clients\/([^/]+)$/);
            if (clientMatch && method === 'GET') {
                return handleGetMemberClientDetail(env.DB, memberContext, clientMatch[1]);
            }

            if (path === '/api/member/billing' && method === 'GET') {
                return handleGetMemberBilling(env.DB, memberContext);
            }

            if ((path === '/api/member/website/editor' && ['GET','PUT'].includes(method)) ||
                (['/api/member/website/editor/listings','/api/member/website/editor/preview'].includes(path) && method === 'GET') ||
                (path === '/api/member/website/editor/media' && method === 'POST')) {
                return websiteEditor(request, env, memberContext);
            }

            if (path === '/api/member/website' && method === 'GET') {
                return (await import('./api.js')).handleGetMemberWebsiteConfig(env.DB, memberContext, env);
            }

            if (path === '/api/member/website' && method === 'PUT') {
                const body = await request.json();
                return (await import('./api.js')).handleUpdateMemberWebsiteConfig(env.DB, memberContext, body, env);
            }

            if (path === '/api/member/website/preview-token' && method === 'POST') {
                return (await import('./api.js')).handleCreateMemberWebsitePreviewToken(env.DB, memberContext, env);
            }

            if (path === '/api/member/domain-status' && method === 'GET') {
                return (await import('./api.js')).handleGetMemberDomainStatus(env.DB, memberContext, env);
            }

            if (path === '/api/member/domains/request' && method === 'POST') {
                const body = await request.json();
                return (await import('./api.js')).handleRequestMemberDomain(env.DB, memberContext, body, env);
            }

            if (path === '/api/member/domains/check-connection' && method === 'POST') {
                return (await import('./api.js')).handleRefreshMemberDomainStatus(env.DB, memberContext, env);
            }

            if (path === '/api/member/domain-binding' && method === 'DELETE') {
                return (await import('./api.js')).handleRemoveMemberDomain(env.DB, memberContext, env);
            }

            return error('Member API endpoint not found', 404);
        }

        return new Response('Not Found', { status: 404, headers: SECURITY_HEADERS });
    },
    async scheduled(event,env,ctx) {
        ctx.waitUntil(processOwnerNotifications({db:env.DB,env}));
    }
};
