import { websiteEditorMarkup, websiteEditorScript } from './website-editor-ui.js';
import { assistantManagementScript } from '../sneak-assistant/manage-ui.js';
import { listingPagesMarkup, listingPagesScript } from './listing-pages-ui.js';
import { contactsDashboardScript } from '../sneak-shared/contacts-ui.js';
/**
 * sneak-member/ui.js
 * 
 * Single-Page Application for SNEAK Member Self-Service Portal:
 * - Overview KPI Dashboard
 * - Clients & Authenticated Buyer Activity Timeline (Phase 7.3C2B)
 * - Website & Custom Domain Provisioning
 * - Custom Branding & Color Palette
 * - Widget Config & HTML Embed Snippets
 * - Captured Inquiries & Leads
 * - GrowthZone Billing Alignment
 */

export function renderMemberUI() {
    return `<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>SNEAK IDX — Member Portal</title>
    <link rel="preconnect" href="https://fonts.googleapis.com">
    <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
    <link href="https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;500&display=swap" rel="stylesheet">
    <style>
        :root {
            --bg-base: #f3f6fa;
            --bg-surface: #ffffff;
            --bg-surface-elevated: #edf3fa;
            --bg-surface-highlight: #cdd8e7;
            --border-subtle: #e7edf5;
            --border-strong: #cdd8e7;
            --text-primary: #17283d;
            --text-secondary: #435770;
            --text-muted: #536781;
            --accent-primary: #225ca0;
            --accent-hover: #194983;
            --accent-glow: rgba(59, 130, 246, 0.15);
            --success: #147352;
            --warning: #875015;
            --danger: #b53442;
            --purple: #8b5cf6;
            --radius-sm: 6px;
            --radius-md: 8px;
            --radius-lg: 12px;
            --radius-full: 9999px;
            --shadow-sm: 0 1px 2px 0 rgba(0, 0, 0, 0.05);
            --shadow-lg: 0 10px 15px -3px rgba(0, 0, 0, 0.2), 0 4px 6px -2px rgba(0, 0, 0, 0.1);
        }

        * { box-sizing: border-box; margin: 0; padding: 0; }
        body {
            font-family: 'Plus Jakarta Sans', -apple-system, BlinkMacSystemFont, sans-serif;
            background: var(--bg-base);
            color: var(--text-primary);
            min-height: 100vh;
            display: flex;
            flex-direction: column;
            line-height: 1.5;
        }

        /* Typography */
        h1, h2, h3, h4 { font-weight: 700; color: var(--text-primary); }
        code, pre { font-family: 'JetBrains Mono', monospace; font-size: 0.875rem; }

        /* App Layout */
        .app-container { display: flex; flex: 1; min-height: 100vh; }
        .sidebar {
            width: 260px;
            background: var(--bg-surface);
            border-right: 1px solid var(--border-subtle);
            display: flex;
            flex-direction: column;
            flex-shrink: 0;
        }
        .sidebar-header {
            padding: 24px 20px;
            border-bottom: 1px solid var(--border-subtle);
            display: flex;
            align-items: center;
            gap: 12px;
        }
        .brand-badge {
            background: linear-gradient(135deg, #2563eb, #1d4ed8);
            color: #fff;
            padding: 4px 8px;
            border-radius: var(--radius-md);
            font-weight: 800;
            font-size: 0.75rem;
            letter-spacing: 0.05em;
        }
        .sidebar-nav { padding: 16px 12px; display: flex; flex-direction: column; gap: 4px; flex: 1; overflow-y: auto; }
        .nav-item {
            display: flex;
            align-items: center;
            gap: 12px;
            padding: 10px 14px;
            color: var(--text-secondary);
            text-decoration: none;
            border-radius: var(--radius-md);
            font-weight: 500;
            font-size: 0.9rem;
            transition: all 0.15s ease;
            cursor: pointer;
            user-select: none;
        }
        .nav-item:hover { background: var(--bg-surface-elevated); color: var(--text-primary); }
        .nav-item.active { background: var(--accent-glow); color: var(--accent-primary); font-weight: 600; }

        .main-content { flex: 1; display: flex; flex-direction: column; background: var(--bg-base); min-width: 0; }
        .topbar {
            height: 64px;
            border-bottom: 1px solid var(--border-subtle);
            display: flex;
            align-items: center;
            justify-content: space-between;
            padding: 0 32px;
            background: var(--bg-surface);
            flex-shrink: 0;
        }
        .page-content { padding: 32px; flex: 1; overflow-y: auto; }

        /* Cards & Metrics */
        .grid-cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 16px; margin-bottom: 28px; }
        .stat-card {
            background: var(--bg-surface);
            border: 1px solid var(--border-subtle);
            border-radius: var(--radius-lg);
            padding: 20px;
        }
        .stat-label { color: var(--text-muted); font-size: 0.78rem; font-weight: 600; text-transform: uppercase; letter-spacing: 0.05em; margin-bottom: 8px; }
        .stat-val { font-size: 1.65rem; font-weight: 800; color: var(--text-primary); }

        .panel {
            background: var(--bg-surface);
            border: 1px solid var(--border-subtle);
            border-radius: var(--radius-lg);
            padding: 24px;
            margin-bottom: 24px;
        }
        .panel-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 20px; flex-wrap: wrap; gap: 12px; }

        /* Forms & Buttons */
        .form-group { margin-bottom: 16px; }
        .form-label { display: block; font-size: 0.85rem; font-weight: 600; color: var(--text-secondary); margin-bottom: 6px; }
        .form-control {
            width: 100%;
            padding: 10px 14px;
            background: var(--bg-base);
            border: 1px solid var(--border-strong);
            border-radius: var(--radius-md);
            color: var(--text-primary);
            font-size: 0.9rem;
            outline: none;
            transition: border-color 0.15s ease;
            font-family: inherit;
        }
        .form-control:focus { border-color: var(--accent-primary); }
        .form-select {
            padding: 8px 12px;
            background: var(--bg-base);
            border: 1px solid var(--border-strong);
            border-radius: var(--radius-md);
            color: var(--text-primary);
            font-size: 0.875rem;
            outline: none;
        }

        .btn {
            padding: 9px 16px;
            border-radius: var(--radius-md);
            font-weight: 600;
            font-size: 0.875rem;
            cursor: pointer;
            border: none;
            display: inline-flex;
            align-items: center;
            gap: 8px;
            font-family: inherit;
            transition: all 0.15s ease;
            text-decoration: none;
        }
        .btn-primary { background: var(--accent-primary); color: #fff; }
        .btn-primary:hover { background: var(--accent-hover); }
        .btn-secondary { background: var(--bg-surface-elevated); color: var(--text-primary); border: 1px solid var(--border-strong); }
        .btn-secondary:hover { background: var(--bg-surface-highlight); }
        .btn-danger { background: rgba(239, 68, 68, 0.1); color: var(--danger); border: 1px solid rgba(239, 68, 68, 0.2); }
        .btn-danger:hover { background: var(--danger); color: #fff; }
        .btn-sm { padding: 6px 12px; font-size: 0.8rem; }

        .badge { display: inline-flex; align-items: center; padding: 4px 10px; border-radius: 9999px; font-size: 0.75rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.05em; }
        .badge-success { background: rgba(16, 185, 129, 0.15); color: var(--success); border: 1px solid rgba(16, 185, 129, 0.25); }
        .badge-warning { background: rgba(245, 158, 11, 0.15); color: var(--warning); border: 1px solid rgba(245, 158, 11, 0.25); }
        .badge-danger { background: rgba(239, 68, 68, 0.15); color: var(--danger); border: 1px solid rgba(239, 68, 68, 0.25); }
        .badge-purple { background: rgba(139, 92, 246, 0.15); color: var(--purple); border: 1px solid rgba(139, 92, 246, 0.25); }
        .badge-info { background: rgba(59, 130, 246, 0.15); color: var(--accent-primary); border: 1px solid rgba(59, 130, 246, 0.25); }

        .table-responsive { width: 100%; overflow-x: auto; margin-top: 16px; }
        .table { width: 100%; border-collapse: collapse; text-align: left; font-size: 0.875rem; }
        .table th { padding: 12px 16px; border-bottom: 1px solid var(--border-strong); color: var(--text-muted); font-weight: 600; text-transform: uppercase; font-size: 0.75rem; letter-spacing: 0.05em; white-space: nowrap; }
        .table td { padding: 14px 16px; border-bottom: 1px solid var(--border-subtle); color: var(--text-primary); vertical-align: middle; }
        .table tbody tr:hover { background: var(--bg-surface-elevated); }

        .code-box {
            background: var(--bg-base);
            border: 1px solid var(--border-strong);
            border-radius: var(--radius-md);
            padding: 14px;
            font-family: 'JetBrains Mono', monospace;
            font-size: 0.825rem;
            color: #38bdf8;
            margin: 12px 0 16px;
            overflow-x: auto;
            white-space: pre-wrap;
            word-break: break-all;
        }

        /* Modal & Drawer */
        .modal-overlay {
            position: fixed;
            top: 0; left: 0; right: 0; bottom: 0;
            background: rgba(0, 0, 0, 0.7);
            backdrop-filter: blur(4px);
            display: none;
            justify-content: center;
            align-items: center;
            z-index: 1000;
            padding: 20px;
        }
        .modal-overlay.open { display: flex; }
        .modal-card {
            background: var(--bg-surface);
            border: 1px solid var(--border-strong);
            border-radius: var(--radius-lg);
            width: 100%;
            max-width: 900px;
            max-height: 90vh;
            display: flex;
            flex-direction: column;
            box-shadow: var(--shadow-lg);
        }
        .modal-header {
            padding: 20px 24px;
            border-bottom: 1px solid var(--border-subtle);
            display: flex;
            justify-content: space-between;
            align-items: center;
        }
        .modal-body { padding: 24px; overflow-y: auto; overflow-x: hidden; flex: 1; min-width: 0; }
        .modal-close-btn { background: transparent; border: none; color: var(--text-secondary); font-size: 1.5rem; cursor: pointer; padding: 4px; line-height: 1; }
        .modal-close-btn:hover { color: var(--text-primary); }

        /* Timeline Components */
        .timeline { position: relative; padding-left: 28px; margin-top: 16px; }
        .timeline::before { content: ''; position: absolute; left: 10px; top: 8px; bottom: 8px; width: 2px; background: var(--border-strong); }
        .timeline-item { position: relative; margin-bottom: 24px; }
        .timeline-item:last-child { margin-bottom: 0; }
        .timeline-marker {
            position: absolute;
            left: -28px;
            top: 2px;
            width: 22px;
            height: 22px;
            border-radius: 50%;
            background: var(--bg-surface-elevated);
            border: 2px solid var(--accent-primary);
            display: flex;
            align-items: center;
            justify-content: center;
            font-size: 10px;
        }
        .timeline-content {
            background: var(--bg-base);
            border: 1px solid var(--border-subtle);
            border-radius: var(--radius-md);
            padding: 14px 16px;
        }
        .timeline-meta { display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px; font-size: 0.8rem; color: var(--text-muted); }
        .timeline-title { font-size: 0.95rem; font-weight: 700; color: var(--text-primary); margin-bottom: 4px; }

        /* Property Mini-Card in Detail/Timeline */
        .mini-listing-card {
            display: flex;
            gap: 12px;
            background: var(--bg-surface);
            border: 1px solid var(--border-strong);
            border-radius: var(--radius-sm);
            padding: 10px;
            margin-top: 8px;
            align-items: center;
        }
        .mini-listing-img { width: 64px; height: 48px; border-radius: 4px; object-fit: cover; background: #1e293b; flex-shrink: 0; }
        .mini-listing-info { flex: 1; min-width: 0; }
        .mini-listing-price { font-weight: 700; color: var(--text-primary); font-size: 0.9rem; }
        .mini-listing-addr { color: var(--text-secondary); font-size: 0.8rem; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }

        .properties-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(220px, 1fr)); gap: 14px; margin-top: 14px; }
        .property-grid-card {
            background: var(--bg-base);
            border: 1px solid var(--border-subtle);
            border-radius: var(--radius-md);
            overflow: hidden;
            display: flex;
            flex-direction: column;
        }
        .property-grid-card img { width: 100%; height: 130px; object-fit: cover; background: #1e293b; }
        .property-grid-body { padding: 10px 12px; flex: 1; }

        /* Tabs inside Client Detail Modal */
        button.nav-item { font-family: inherit; text-align: left; width: 100%; border: 0; background: transparent; }
        button.nav-item.active { background: var(--accent-glow); }
        .idx-site-settings summary { display: list-item; }
        .idx-site-settings button { padding-left: 24px; }
        .subtab-nav { display: flex; gap: 8px; border-bottom: 1px solid var(--border-subtle); margin-bottom: 20px; padding-bottom: 8px; }
        .subtab-btn { background: transparent; border: none; color: var(--text-secondary); padding: 8px 14px; font-weight: 600; font-size: 0.875rem; border-radius: var(--radius-md); cursor: pointer; }
        .subtab-btn.active { background: var(--bg-surface-elevated); color: var(--accent-primary); }

        /* Responsive Breakpoints */
        @media (max-width: 1024px) {
            .sidebar { width: 220px; }
            .page-content { padding: 20px; }
            .topbar { padding: 0 20px; }
        }
        @media (max-width: 768px) {
            .app-container { flex-direction: column; }
            .sidebar { width: 100%; border-right: none; border-bottom: 1px solid var(--border-subtle); }
            .sidebar-nav { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); overflow:visible; padding:10px; }
            .sidebar-nav .idx-site-settings { grid-column:1/-1; }
            .sidebar-nav .nav-item { white-space:normal; }
            .grid-cards { grid-template-columns: 1fr; }
            .modal-overlay { padding: 8px; }
            .modal-card { max-height: calc(100vh - 16px); max-height: calc(100dvh - 16px); padding: 0; }
            .modal-header { padding: 16px; align-items: flex-start; gap: 8px; }
            .modal-body { padding: 14px; }
            #clientDetailEmail { overflow-wrap: anywhere; }
            #clientDetailModal .grid-cards { grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 10px; }
            #clientDetailModal .stat-card { min-width: 0; padding: 12px !important; }
            #clientDetailModal .stat-label { font-size: 0.68rem; overflow-wrap: anywhere; }
            .subtab-nav { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 6px; overflow: hidden; }
            .subtab-btn { min-width: 0; padding: 8px 6px; font-size: 0.76rem; white-space: normal; line-height: 1.25; }
            .properties-grid { grid-template-columns: 1fr; }
            .timeline { padding-left: 24px; }
            .timeline-meta { align-items: flex-start; flex-wrap: wrap; gap: 5px; }
        }
    </style>
</head>
<body>
    <!-- Auth / Login Screen -->
    <div id="authScreen" style="display: flex; align-items: center; justify-content: center; min-height: 100vh; padding: 20px;">
        <div style="background: var(--bg-surface); border: 1px solid var(--border-subtle); border-radius: var(--radius-lg); padding: 40px; width: 100%; max-width: 440px; box-shadow: var(--shadow-lg);">
            <div style="display: flex; align-items: center; gap: 10px; margin-bottom: 24px;">
                <span class="brand-badge">CCOR IDX</span>
                <h2 style="font-size: 1.3rem;">Member Portal</h2>
            </div>
            <p style="color: var(--text-secondary); font-size: 0.9rem; margin-bottom: 24px;">
                Sign in to manage your MLS IDX sites, client buyer activity, custom domains, widgets, and leads.
            </p>
            <div id="loginMsg" style="display: none; padding: 12px; border-radius: var(--radius-md); font-size: 0.875rem; margin-bottom: 20px;"></div>
            <form id="magicLoginForm">
                <div class="form-group">
                    <label class="form-label" for="memberEmail">REALTOR® Email Address</label>
                    <input type="email" id="memberEmail" class="form-control" placeholder="agent@example.com" required autofocus>
                </div>
                <button type="submit" id="loginBtn" class="btn btn-primary" style="width: 100%; justify-content: center; padding: 12px;">
                    Send Magic Sign-In Link
                </button>
            </form>
        </div>
    </div>

    <!-- App Container -->
    <div id="appContainer" class="app-container" style="display: none;">
        <aside class="sidebar">
            <div class="sidebar-header">
                <span class="brand-badge">CCOR IDX</span>
                <span style="font-weight: 700; font-size: 0.95rem;">Member Portal</span>
            </div>
            <nav class="sidebar-nav" aria-label="Member workspace">
                <button type="button" class="nav-item active" data-tab="overview" aria-current="page" onclick="switchTab('overview')">Home</button>
                <button type="button" class="nav-item" data-tab="listing-pages" onclick="switchTab('listing-pages')">Listing pages &amp; analytics</button>
                <button type="button" class="nav-item" data-tab="clients" onclick="switchTab('clients')">Clients</button>
                <button type="button" class="nav-item" data-tab="contacts" onclick="switchTab('contacts')">Contacts & Email</button>
                <button type="button" class="nav-item" data-tab="leads" onclick="switchTab('leads')">Leads</button>
                <details class="idx-site-settings">
                    <summary class="nav-item">Website setup &amp; billing</summary>
                    <button type="button" class="nav-item" data-tab="website-editor" onclick="switchTab('website-editor')">Website Editor</button>
                    <button type="button" class="nav-item" data-tab="domains" onclick="switchTab('domains')">Website & Domains</button>
                    <button type="button" class="nav-item" data-tab="branding" onclick="switchTab('branding')">Branding</button>
                    <button type="button" class="nav-item" data-tab="widgets" onclick="switchTab('widgets')">Widgets</button>
                    <button type="button" class="nav-item" data-tab="assistant" onclick="switchTab('assistant')">Website assistant</button>
                    <button type="button" class="nav-item" data-tab="embed" onclick="switchTab('embed')">Embed Code</button>
                    <button type="button" class="nav-item" data-tab="billing" onclick="switchTab('billing')">Subscription & Billing</button>
                </details>
            </nav>
            <div style="padding: 16px; border-top: 1px solid var(--border-subtle);">
                <button class="btn btn-secondary" style="width: 100%; justify-content: center;" onclick="logout()">Sign Out</button>
            </div>
        </aside>

        <main class="main-content">
            <header class="topbar">
                <div id="accountTitle" style="font-weight: 700;">Loading account...</div>
                <div id="entitlementBadge"></div>
            </header>

            <div class="page-content">
                <!-- Overview Tab -->
                <div id="tab-overview" class="tab-pane">
                    <section class="panel idx-start">
                        <h1>Your IDX workspace</h1>
                        <p>Publish a listing, follow up with buyers, or add property search to your website.</p>
                        <div class="idx-launch">
                            <button class="idx-workspace-link" onclick="switchTab('listing-pages')"><strong>Listing pages &amp; analytics</strong><span>Publish property pages and track their activity</span></button>
                            <button class="idx-workspace-link" onclick="switchTab('contacts')"><strong>Contacts &amp; inquiries</strong><span>See who’s looking and follow up</span></button>
                            <button class="idx-workspace-link" onclick="switchTab('embed')"><strong>Website integrations</strong><span>Connect search and listing widgets</span></button>
                            <button class="idx-workspace-link" onclick="switchTab('website-editor')"><strong>Website editor</strong><span>Update your hosted template and content</span></button>
                        </div>
                    </section>
                    <h2 class="idx-section-title">Account activity</h2>
                    <div class="grid-cards">
                        <div class="stat-card">
                            <div class="stat-label">Registered Clients</div>
                            <div class="stat-val" id="statClients">-</div>
                        </div>
                        <div class="stat-card">
                            <div class="stat-label">Active Buyers (7d)</div>
                            <div class="stat-val" id="statActiveClients">-</div>
                        </div>
                        <div class="stat-card">
                            <div class="stat-label">Saved Homes</div>
                            <div class="stat-val" id="statSavedHomes">-</div>
                        </div>
                        <div class="stat-card">
                            <div class="stat-label">Total Leads Captured</div>
                            <div class="stat-val" id="statLeads">-</div>
                        </div>
                        <div class="stat-card">
                            <div class="stat-label">Active MLS Listings</div>
                            <div class="stat-val" id="statListings">-</div>
                        </div>
                        <div class="stat-card">
                            <div class="stat-label">Subscription Status</div>
                            <div class="stat-val" style="font-size: 1.25rem;" id="statBilling">-</div>
                        </div>
                    </div>

                    <div class="panel">
                        <div class="panel-header">
                            <h3>IDX Site Configuration</h3>
                            <button class="btn btn-secondary" onclick="switchTab('embed')">Get Embed Snippets</button>
                        </div>
                        <div id="siteDetails"></div>
                    </div>
                </div>

                ${listingPagesMarkup}
                ${websiteEditorMarkup}
                <!-- Clients Tab (Phase 7.3C2B) -->
                <div id="tab-clients" class="tab-pane" style="display: none;">
                    <div class="grid-cards">
                        <div class="stat-card">
                            <div class="stat-label">Total Registered Buyers</div>
                            <div class="stat-val" id="clientKpiTotal">0</div>
                        </div>
                        <div class="stat-card">
                            <div class="stat-label">Active in Last 7 Days</div>
                            <div class="stat-val" id="clientKpiActive7d">0</div>
                        </div>
                        <div class="stat-card">
                            <div class="stat-label">Total Saved Homes</div>
                            <div class="stat-val" id="clientKpiSavedHomes">0</div>
                        </div>
                        <div class="stat-card">
                            <div class="stat-label">Active Saved Searches</div>
                            <div class="stat-val" id="clientKpiSavedSearches">0</div>
                        </div>
                    </div>

                    <div class="panel">
                        <div class="panel-header">
                            <div>
                                <h3>Authenticated Buyer Clients</h3>
                                <p style="color: var(--text-secondary); font-size: 0.85rem; margin-top: 4px;">
                                    Track authenticated buyers using your CCOR IDX website, their saved homes, and real-time engagement activity.
                                </p>
                            </div>
                        </div>

                        <!-- Search & Filter Controls -->
                        <div style="display: flex; gap: 12px; margin-bottom: 20px; flex-wrap: wrap; align-items: center; justify-content: space-between;">
                            <div style="display: flex; gap: 12px; flex: 1; min-width: 260px; max-width: 500px;">
                                <input type="text" id="clientSearchInput" class="form-control" placeholder="Search by buyer email..." oninput="debounceClientSearch()">
                            </div>
                            <div style="display: flex; gap: 12px; align-items: center;">
                                <label style="font-size: 0.85rem; color: var(--text-secondary); white-space: nowrap;">Sort by:</label>
                                <select id="clientSortSelect" class="form-select" onchange="loadClients(1)">
                                    <option value="recently_active">Recently Active</option>
                                    <option value="newest">Newest Registered</option>
                                    <option value="saved_homes">Most Saved Homes</option>
                                    <option value="saved_searches">Most Saved Searches</option>
                                </select>
                            </div>
                        </div>

                        <div class="table-responsive">
                            <table class="table">
                                <thead>
                                    <tr>
                                        <th>Buyer Email</th>
                                        <th>Site</th>
                                        <th>Status</th>
                                        <th>Last Active</th>
                                        <th>Saved Homes</th>
                                        <th>Saved Searches</th>
                                        <th>Inquiries</th>
                                        <th>Actions</th>
                                    </tr>
                                </thead>
                                <tbody id="clientsTableBody">
                                    <tr><td colspan="8" style="text-align: center; color: var(--text-muted); padding: 32px;">Loading clients...</td></tr>
                                </tbody>
                            </table>
                        </div>

                        <!-- Pagination Controls -->
                        <div id="clientPaginationBar" style="display: flex; justify-content: space-between; align-items: center; margin-top: 20px; padding-top: 16px; border-top: 1px solid var(--border-subtle);">
                            <div id="clientPageInfo" style="font-size: 0.85rem; color: var(--text-muted);">Page 1 of 1</div>
                            <div style="display: flex; gap: 8px;">
                                <button id="clientPrevBtn" class="btn btn-secondary btn-sm" onclick="changeClientPage(-1)" disabled>Previous</button>
                                <button id="clientNextBtn" class="btn btn-secondary btn-sm" onclick="changeClientPage(1)" disabled>Next</button>
                            </div>
                        </div>
                    </div>
                </div>

                <!-- Domains Tab -->
                <div id="tab-domains" class="tab-pane" style="display: none;">
                    <div class="panel">
                        <div class="panel-header">
                            <h3>Authorized Website Domains</h3>
                        </div>
                        <p style="color: var(--text-secondary); font-size: 0.875rem; margin-bottom: 20px;">
                            Add the hostname of your website where your IDX widget will be embedded. Newly added domains require administrator verification before live serving.
                        </p>
                        <form id="addDomainForm" style="display: flex; gap: 12px; margin-bottom: 24px;">
                            <input type="text" id="newDomainInput" class="form-control" placeholder="myrealtywebsite.com" required style="max-width: 360px;">
                            <button type="submit" class="btn btn-primary">Add Domain</button>
                        </form>
                        <div class="table-responsive">
                            <table class="table">
                                <thead>
                                    <tr>
                                        <th>Domain</th>
                                        <th>Verification Status</th>
                                        <th>Added Date</th>
                                        <th>Actions</th>
                                    </tr>
                                </thead>
                                <tbody id="domainsTableBody"></tbody>
                            </table>
                        </div>
                    </div>
                </div>

                <!-- Branding Tab -->
                <div id="tab-branding" class="tab-pane" style="display: none;">
                    <div class="panel" style="max-width: 600px;">
                        <div class="panel-header">
                            <h3>Custom Brand Styling</h3>
                        </div>
                        <form id="brandingForm">
                            <div class="form-group">
                                <label class="form-label">Display Name / Title</label>
                                <input type="text" id="brandDisplayName" class="form-control">
                            </div>
                            <div class="form-group">
                                <label class="form-label">Brokerage Name</label>
                                <input type="text" id="brandBrokerage" class="form-control">
                            </div>
                            <div style="display: grid; grid-template-columns: 1fr 1fr; gap: 16px;">
                                <div class="form-group">
                                    <label class="form-label">Primary Color (Hex)</label>
                                    <input type="text" id="brandPrimaryColor" class="form-control" placeholder="#1a365d">
                                </div>
                                <div class="form-group">
                                    <label class="form-label">Secondary Accent Color</label>
                                    <input type="text" id="brandSecondaryColor" class="form-control" placeholder="#2596be">
                                </div>
                            </div>
                            <div class="form-group">
                                <label class="form-label">Logo URL</label>
                                <input type="url" id="brandLogoUrl" class="form-control" placeholder="https://example.com/logo.png">
                            </div>
                            <div class="form-group">
                                <label class="form-label">Agent Headshot URL</label>
                                <input type="url" id="brandPhotoUrl" class="form-control" placeholder="https://example.com/photo.jpg">
                            </div>
                            <button type="submit" class="btn btn-primary">Save Branding Changes</button>
                        </form>
                    </div>
                </div>

                <!-- Widgets Tab -->
                <div id="tab-widgets" class="tab-pane" style="display: none;">
                    <div class="panel">
                        <div class="panel-header">
                            <h3>IDX Widget Configuration & Presets</h3>
                        </div>
                        <p style="color: var(--text-secondary); font-size: 0.875rem; margin-bottom: 20px;">
                            Configure customized embeds for your website, including agent-featured listings, upcoming open houses, and pre-filtered community or price range landing pages.
                        </p>
                        
                        <div style="display: grid; grid-template-columns: repeat(auto-fit, minmax(280px, 1fr)); gap: 16px;">
                            <div style="background: #f8fafc; border: 1px solid var(--border); border-radius: 8px; padding: 18px;">
                                <h4 style="margin: 0 0 6px 0; color: var(--text); font-size: 1rem;"><i class="fas fa-star" style="color: #f59e0b;"></i> Featured Agent Listings</h4>
                                <p style="font-size: 0.8rem; color: var(--text-secondary); margin-bottom: 12px;">Display listings specifically from your agent MLS ID or selected agents with your branded photo avatar and reciprocity badge.</p>
                                <button class="btn btn-secondary btn-sm" onclick="selectPreset('featured'); switchTab('embed')">Configure Featured Embed</button>
                            </div>
                            <div style="background: #f8fafc; border: 1px solid var(--border); border-radius: 8px; padding: 18px;">
                                <h4 style="margin: 0 0 6px 0; color: var(--text); font-size: 1rem;"><i class="fas fa-door-open" style="color: #10b981;"></i> Open Houses Showcase</h4>
                                <p style="font-size: 0.8rem; color: var(--text-secondary); margin-bottom: 12px;">Show active upcoming weekend open house listings with formatted day/time calendar tags (e.g. Open Sun 1PM-3PM).</p>
                                <button class="btn btn-secondary btn-sm" onclick="selectPreset('openhouses'); switchTab('embed')">Configure Open Houses Embed</button>
                            </div>
                            <div style="background: #f8fafc; border: 1px solid var(--border); border-radius: 8px; padding: 18px;">
                                <h4 style="margin: 0 0 6px 0; color: var(--text); font-size: 1rem;"><i class="fas fa-map-marked-alt" style="color: #2596be;"></i> Route Landing Pages</h4>
                                <p style="font-size: 0.8rem; color: var(--text-secondary); margin-bottom: 12px;">Auto-detect city, price range, and property type directly from WordPress/CMS URLs like <code>/homes-for-sale-in-estero-fl-1500000-to-2500000</code>.</p>
                                <button class="btn btn-secondary btn-sm" onclick="selectPreset('landing'); switchTab('embed')">Configure Route Landing Page</button>
                            </div>
                            <div style="background: #f8fafc; border: 1px solid var(--border); border-radius: 8px; padding: 18px;">
                                <h4 style="margin: 0 0 6px 0; color: var(--text); font-size: 1rem;"><i class="fas fa-search" style="color: var(--primary);"></i> Full MLS Search</h4>
                                <p style="font-size: 0.8rem; color: var(--text-secondary); margin-bottom: 12px;">Complete interactive map and responsive listing search for all market inventory.</p>
                                <button class="btn btn-secondary btn-sm" onclick="selectPreset('search'); switchTab('embed')">Configure Search Embed</button>
                            </div>
                        </div>
                    </div>
                </div>

<div id="tab-contacts" class="tab-pane" style="display:none"><div class="panel" id="idxContacts" aria-live="polite"><p>Loading contacts…</p></div></div>
                <div id="tab-assistant" class="tab-pane" style="display:none"><div class="panel"><h3>Website assistant</h3><div id="idxAssistantSettings"></div></div></div>
                <!-- Embed Tab -->
                <div id="tab-embed" class="tab-pane" style="display: none;">
                    <!-- Interactive Embed Generator -->
                    <div class="panel">
                        <div class="panel-header">
                            <h3>Custom Widget & Landing Page Generator</h3>
                        </div>
                        <p style="color: var(--text-secondary); font-size: 0.875rem; margin-bottom: 20px;">
                            Customize your IDX widget with agent filtering, city constraints, price ranges, or dynamic URL slug auto-detection. The HTML snippet updates live below.
                        </p>

                        <div style="display: grid; grid-template-columns: repeat(auto-fit, minmax(240px, 1fr)); gap: 16px; margin-bottom: 20px;">
                            <div class="form-group">
                                <label class="form-label">Widget Purpose</label>
                                <select id="builderWidgetType" class="form-control" onchange="updateCustomEmbedCode()">
                                    <option value="search">Full Search & Map</option>
                                    <option value="grid">Listing Grid (4-Across Showcase)</option>
                                    <option value="lead-capture">Contact & Sign-In Popup</option>
                                    <option value="quick-search">Quick Search Bar (Heading & Redirect)</option>
                                    <option value="featured">Featured Agent Listings (Photo Badge)</option>
                                    <option value="openhouses">Upcoming Open Houses</option>
                                    <option value="landing">Pre-Filtered City & Price Landing Page</option>
                                </select>
                            </div>
                            <div class="form-group">
                                <label class="form-label">Agent MLS ID(s)</label>
                                <input type="text" id="builderAgentId" class="form-control" placeholder="e.g. 633942 or 633942, N629729" oninput="updateCustomEmbedCode()">
                                <small style="font-size: 0.72rem; color: var(--text-muted);">Leave blank for all agents, or specify MLS IDs to show only their listings.</small>
                            </div>
                            <div class="form-group">
                                <label class="form-label">Target City</label>
                                <input type="text" id="builderCity" class="form-control" placeholder="e.g. Fort Myers Beach or Estero" oninput="updateCustomEmbedCode()">
                            </div>
                            <div class="form-group">
                                <label class="form-label">Property Type</label>
                                <select id="builderPropType" class="form-control" onchange="updateCustomEmbedCode()">
                                    <option value="">All Types (Residential, Condo, Land, etc.)</option>
                                    <option value="sale">Residential For Sale</option>
                                    <option value="condo">Condominium</option>
                                    <option value="land">Residential Lots & Land</option>
                                    <option value="rental">Residential Lease / Rental</option>
                                    <option value="commercial">Commercial Real Estate</option>
                                </select>
                            </div>
                            <div class="form-group">
                                <label class="form-label">Min Price ($)</label>
                                <input type="number" id="builderMinPrice" class="form-control" placeholder="e.g. 350000 or 1500000" oninput="updateCustomEmbedCode()">
                            </div>
                            <div class="form-group">
                                <label class="form-label">Max Price ($)</label>
                                <input type="number" id="builderMaxPrice" class="form-control" placeholder="e.g. 500000 or 2500000" oninput="updateCustomEmbedCode()">
                            </div>
                        </div>

                        <div style="display: flex; gap: 24px; flex-wrap: wrap; margin-bottom: 20px; padding: 12px 16px; background: #f8fafc; border-radius: 8px; border: 1px solid var(--border);">
                            <label style="display: flex; align-items: center; gap: 8px; font-size: 0.85rem; cursor: pointer; color: var(--text);">
                                <input type="checkbox" id="builderRouteMode" checked onchange="updateCustomEmbedCode()">
                                <span><strong>URL Route Auto-Detection</strong> (Detects city & price from page slug like <code>/homes-for-sale-in-estero-fl-1500000-to-2500000</code>)</span>
                            </label>
                            <label style="display: flex; align-items: center; gap: 8px; font-size: 0.85rem; cursor: pointer; color: var(--text);">
                                <input type="checkbox" id="builderOpenHouses" onchange="updateCustomEmbedCode()">
                                <span><strong>Open Houses Only</strong></span>
                            </label>
                        </div>

                        <div style="display: flex; gap: 24px; flex-wrap: wrap; margin-bottom: 20px; padding: 12px 16px; background: #f0fdf4; border-radius: 8px; border: 1px solid #bbf7d0;">
                            <label style="display: flex; align-items: center; gap: 8px; font-size: 0.85rem; cursor: pointer; color: var(--text);">
                                <input type="checkbox" id="builderPinOwn" checked onchange="updateCustomEmbedCode()">
                                <span><strong>📌 Pin My Listings First</strong> (Pins your listings to the top of all search results)</span>
                            </label>
                        </div>

                        <div style="display: grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-bottom: 20px;">
                            <div class="form-group">
                                <label class="form-label">📌 Pin Chosen Agent MLS ID(s)</label>
                                <input type="text" id="builderPinAgents" class="form-control" placeholder="e.g. 633942, 642811" oninput="updateCustomEmbedCode()">
                                <small style="font-size: 0.72rem; color: var(--text-muted);">Listings from these agents will appear first before other search results.</small>
                            </div>
                            <div class="form-group">
                                <label class="form-label">📌 Pin Specific Listing Key(s)</label>
                                <input type="text" id="builderPinListings" class="form-control" placeholder="e.g. 224012345, 224098765" oninput="updateCustomEmbedCode()">
                                <small style="font-size: 0.72rem; color: var(--text-muted);">Specific listings pinned to the very top in exact priority order.</small>
                            </div>
                        </div>

                        <div class="form-group" style="margin-bottom: 20px;">
                            <label class="form-label">Custom Page Title / Heading (Optional)</label>
                            <input type="text" id="builderHeading" class="form-control" placeholder="e.g. Homes for Sale in Fort Myers Beach, FL $350,000 to $500,000" oninput="updateCustomEmbedCode()">
                        </div>

                        <div class="form-group" id="builderRedirectGroup" style="display:none; margin-bottom:20px;">
                            <label class="form-label" for="builderRedirect">Search results page URL</label>
                            <input type="text" id="builderRedirect" class="form-control" placeholder="/quick-search" oninput="updateCustomEmbedCode()">
                            <small>Keep the hosted results page or enter the URL of a page with your Full Search &amp; Map widget.</small>
                        </div>
                        <h4 style="margin: 0 0 8px 0; font-size: 0.95rem; color: var(--text);">Generated HTML Embed Snippet</h4>
                        <div class="code-box" id="customGeneratedSnippet">Loading snippet...</div>
                        <div style="display: flex; gap: 12px; margin-top: 12px;">
                            <button class="btn btn-primary" onclick="copySnippet('customGeneratedSnippet')">Copy Custom HTML Code</button>
                        </div>
                    </div>

                    <!-- Preset Snippets -->
                    <div class="panel">
                        <div class="panel-header">
                            <h3>Full Search & Map Embed</h3>
                        </div>
                        <p style="color: var(--text-secondary); font-size: 0.875rem;">Standard full-page MLS property search with interactive map.</p>
                        <div class="code-box" id="embedSearchCode">Loading snippet...</div>
                        <button class="btn btn-secondary" onclick="copySnippet('embedSearchCode')">Copy HTML Code</button>
                    </div>

                    <div class="panel">
                        <div class="panel-header">
                            <h3>Agent Featured Listings Embed (with Headshot Avatar)</h3>
                        </div>
                        <p style="color: var(--text-secondary); font-size: 0.875rem;">Pre-configured to show your active and pending listings with photo branding badges.</p>
                        <div class="code-box" id="embedFeaturedCode">Loading snippet...</div>
                        <button class="btn btn-secondary" onclick="copySnippet('embedFeaturedCode')">Copy HTML Code</button>
                    </div>

                    <div class="panel">
                        <div class="panel-header">
                            <h3>Open Houses Showcase Widget</h3>
                        </div>
                        <p style="color: var(--text-secondary); font-size: 0.875rem;">Displays scheduled upcoming open house weekend events.</p>
                        <div class="code-box" id="embedOhCode">Loading snippet...</div>
                        <button class="btn btn-secondary" onclick="copySnippet('embedOhCode')">Copy HTML Code</button>
                    </div>

                    <div class="panel">
                        <div class="panel-header">
                            <h3>Route Auto-Detection Landing Page Embed</h3>
                        </div>
                        <p style="color: var(--text-secondary); font-size: 0.875rem;">Embed on dynamic WordPress template pages matching <code>/homes-for-sale-in-*-fl-*-to-*</code> to automatically render pre-filtered community and price results.</p>
                        <div class="code-box" id="embedLandingCode">Loading snippet...</div>
                        <button class="btn btn-secondary" onclick="copySnippet('embedLandingCode')">Copy HTML Code</button>
                    </div>

                    <div class="panel">
                        <div class="panel-header">
                            <h3>Quick Search Bar Widget</h3>
                        </div>
                        <p style="color: var(--text-secondary); font-size: 0.875rem;">Compact single-line search bar for hero sections.</p>
                        <div class="code-box" id="embedBarCode">Loading snippet...</div>
                        <button class="btn btn-secondary" onclick="copySnippet('embedBarCode')">Copy HTML Code</button>
                    </div>
                </div>

                <!-- Leads Tab -->
                <div id="tab-leads" class="tab-pane" style="display: none;">
                    <div class="panel">
                        <div class="panel-header">
                            <h3>Captured Client Inquiries & Leads</h3>
                        </div>
                        <div class="table-responsive">
                            <table class="table">
                                <thead>
                                    <tr>
                                        <th>Client Name</th>
                                        <th>Email</th>
                                        <th>Phone</th>
                                        <th>Listing Key</th>
                                        <th>Date Captured</th>
                                    </tr>
                                </thead>
                                <tbody id="leadsTableBody"></tbody>
                            </table>
                        </div>
                    </div>
                </div>

                <!-- Billing Tab -->
                <div id="tab-billing" class="tab-pane" style="display: none;">
                    <div class="panel" style="max-width: 600px;">
                        <div class="panel-header">
                            <h3>Subscription & Billing</h3>
                        </div>
                        <div id="billingDetails" style="margin-bottom: 24px;"></div>
                        <div style="display: flex; gap: 12px;">
                            <a id="growthzoneLink" href="https://bonitaspringsesterorealtorsfl.growthzoneapp.com/" target="_blank" rel="noopener noreferrer" class="btn btn-primary">
                                Manage Billing in GrowthZone
                            </a>
                        </div>
                    </div>
                </div>
            </div>
        </main>
    </div>

    <!-- Client Detail & Activity Modal / Drawer (Phase 7.3C2B) -->
    <div id="clientDetailModal" class="modal-overlay">
        <div class="modal-card">
            <div class="modal-header">
                <div>
                    <div style="display: flex; align-items: center; gap: 10px;">
                        <h3 id="clientDetailEmail" style="font-size: 1.2rem;">buyer@example.com</h3>
                        <span id="clientDetailStatusBadge" class="badge badge-success">Active</span>
                    </div>
                    <div id="clientDetailMeta" style="color: var(--text-muted); font-size: 0.8rem; margin-top: 4px;">Registered on Site Name</div>
                </div>
                <button class="modal-close-btn" onclick="closeClientDetail()">&times;</button>
            </div>
            
            <div class="modal-body">
                <!-- Engagement Metric Cards -->
                <div class="grid-cards" style="margin-bottom: 20px;">
                    <div class="stat-card" style="padding: 14px;">
                        <div class="stat-label">Saved Homes</div>
                        <div class="stat-val" id="clientDetailSavedHomesCount" style="font-size: 1.3rem;">0</div>
                    </div>
                    <div class="stat-card" style="padding: 14px;">
                        <div class="stat-label">Saved Searches</div>
                        <div class="stat-val" id="clientDetailSavedSearchesCount" style="font-size: 1.3rem;">0</div>
                    </div>
                    <div class="stat-card" style="padding: 14px;">
                        <div class="stat-label">Active Alerts</div>
                        <div class="stat-val" id="clientDetailAlertsCount" style="font-size: 1.3rem;">0</div>
                    </div>
                    <div class="stat-card" style="padding: 14px;">
                        <div class="stat-label">Inquiries</div>
                        <div class="stat-val" id="clientDetailInquiriesCount" style="font-size: 1.3rem;">0</div>
                    </div>
                </div>

                <!-- Subtab Navigation -->
                <div class="subtab-nav">
                    <button class="subtab-btn active" onclick="switchClientSubtab('activity')">Activity Timeline</button>
                    <button class="subtab-btn" onclick="switchClientSubtab('homes')">Saved Homes</button>
                    <button class="subtab-btn" onclick="switchClientSubtab('searches')">Saved Searches & Alerts</button>
                    <button class="subtab-btn" onclick="switchClientSubtab('inquiries')">Inquiries & Leads</button>
                </div>

                <!-- Subtab 1: Activity Timeline -->
                <div id="clientSubtab-activity" class="client-subtab-pane">
                    <div id="clientActivityTimeline" class="timeline">
                        <div style="color: var(--text-muted); font-size: 0.875rem;">Loading activity ledger...</div>
                    </div>
                </div>

                <!-- Subtab 2: Saved Homes -->
                <div id="clientSubtab-homes" class="client-subtab-pane" style="display: none;">
                    <div id="clientSavedHomesGrid" class="properties-grid">
                        <div style="color: var(--text-muted); font-size: 0.875rem;">No saved homes.</div>
                    </div>
                </div>

                <!-- Subtab 3: Saved Searches -->
                <div id="clientSubtab-searches" class="client-subtab-pane" style="display: none;">
                    <div id="clientSavedSearchesList">
                        <div style="color: var(--text-muted); font-size: 0.875rem;">No saved searches.</div>
                    </div>
                </div>

                <!-- Subtab 4: Inquiries -->
                <div id="clientSubtab-inquiries" class="client-subtab-pane" style="display: none;">
                    <div id="clientInquiriesList">
                        <div style="color: var(--text-muted); font-size: 0.875rem;">No inquiries recorded.</div>
                    </div>
                </div>
            </div>
        </div>
    </div>

    <script>${contactsDashboardScript()}</script>
    <script>${assistantManagementScript}</script>
    <script>
        let currentAccount = null;
        let clientCurrentPage = 1;
        let clientTotalPages = 1;
        let clientSearchTimer = null;
        let activeClientId = null;

        function escapeHtml(str) {
            if (str === null || str === undefined) return '';
            return String(str)
                .replace(/&/g, '&amp;')
                .replace(/</g, '&lt;')
                .replace(/>/g, '&gt;')
                .replace(/"/g, '&quot;')
                .replace(/'/g, '&#039;');
        }

        function formatRelativeDate(isoStr) {
            if (!isoStr) return 'Never';
            const date = new Date(isoStr);
            if (isNaN(date.getTime())) return 'Never';
            return date.toLocaleDateString('en-US', { month: 'short', day: 'numeric', year: 'numeric', hour: 'numeric', minute: '2-digit' });
        }

        async function init() {
            const urlParams = new URLSearchParams(window.location.search);
            const token = urlParams.get('token');
            if (token) {
                await verifyMagicToken(token);
                return;
            }

            try {
                const res = await fetch('/api/member/overview');
                if (res.status === 200) {
                    const data = await res.json();
                    renderPortal(data);
                } else {
                    showAuth();
                }
            } catch {
                showAuth();
            }
        }

        function showAuth() {
            document.getElementById('authScreen').style.display = 'flex';
            document.getElementById('appContainer').style.display = 'none';
        }

        async function verifyMagicToken(token) {
            window.location.replace('/api/member/auth/verify?token=' + encodeURIComponent(token));
        }

        document.getElementById('magicLoginForm').addEventListener('submit', async (e) => {
            e.preventDefault();
            const email = document.getElementById('memberEmail').value;
            const btn = document.getElementById('loginBtn');
            btn.disabled = true;
            btn.innerText = 'Sending Link...';

            try {
                const res = await fetch('/api/member/auth/magic-link', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json', 'Origin': window.location.origin },
                    body: JSON.stringify({ email })
                });
                const data = await res.json();
                const msg = document.getElementById('loginMsg');
                msg.style.display = 'block';
                msg.style.background = res.ok ? 'rgba(16, 185, 129, 0.15)' : 'rgba(239, 68, 68, 0.15)';
                msg.style.color = res.ok ? '#10b981' : '#ef4444';
                msg.innerText = data.message || 'Unable to request a sign-in link. Please try again.';
            } catch {
                alert('Failed to send magic link.');
            } finally {
                btn.disabled = false;
                btn.innerText = 'Send Magic Sign-In Link';
            }
        });

        function renderPortal(data) {
            currentAccount = data;
            document.getElementById('authScreen').style.display = 'none';
            document.getElementById('appContainer').style.display = 'flex';

            document.getElementById('accountTitle').innerText = data.account.account_name + ' (' + data.account.plan.toUpperCase() + ')';
            document.getElementById('statClients').innerText = (data.clientsCount || 0).toLocaleString();
            document.getElementById('statActiveClients').innerText = (data.activeClients7dCount || 0).toLocaleString();
            document.getElementById('statSavedHomes').innerText = (data.savedHomesCount || 0).toLocaleString();
            document.getElementById('statListings').innerText = data.inventory?.activeListings?.toLocaleString() || '0';
            document.getElementById('statLeads').innerText = (data.leadsCount || 0).toLocaleString();
            
            // Client KPI cards
            document.getElementById('clientKpiTotal').innerText = (data.clientsCount || 0).toLocaleString();
            document.getElementById('clientKpiActive7d').innerText = (data.activeClients7dCount || 0).toLocaleString();
            document.getElementById('clientKpiSavedHomes').innerText = (data.savedHomesCount || 0).toLocaleString();
            document.getElementById('clientKpiSavedSearches').innerText = (data.savedSearchesCount || 0).toLocaleString();

            const ent = data.billing?.entitlement_status || 'missing';
            const badge = document.getElementById('entitlementBadge');
            if (ent === 'active') {
                badge.innerHTML = '<span class="badge badge-success">Live IDX Active</span>';
                document.getElementById('statBilling').innerText = 'Active';
            } else if (ent === 'grace') {
                badge.innerHTML = '<span class="badge badge-warning">Grace Period</span>';
                document.getElementById('statBilling').innerText = 'Grace Period';
            } else if (ent === 'delinquent') {
                badge.innerHTML = '<span class="badge badge-warning">Payment Attention Required</span>';
                document.getElementById('statBilling').innerText = 'Payment Attention';
            } else if (ent === 'suspended') {
                badge.innerHTML = '<span class="badge badge-danger">Suspended — Contact CCOR</span>';
                document.getElementById('statBilling').innerText = 'Suspended';
            } else if (ent === 'canceled') {
                badge.innerHTML = '<span class="badge badge-danger">Canceled</span>';
                document.getElementById('statBilling').innerText = 'Canceled';
            } else {
                badge.innerHTML = '<span class="badge badge-danger">Not Configured — Contact CCOR</span>';
                document.getElementById('statBilling').innerText = 'Not Configured';
            }

            if (data.site) {
                document.getElementById('siteDetails').innerHTML = \`
                    <div style="display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 16px; margin-top: 12px;">
                        <div><strong style="color: var(--text-muted); font-size: 0.8rem;">SITE KEY:</strong><br><code>\${escapeHtml(data.site.site_key)}</code></div>
                        <div><strong style="color: var(--text-muted); font-size: 0.8rem;">SCOPE TYPE:</strong><br>\${escapeHtml(data.site.scope_type.toUpperCase())}</div>
                        <div><strong style="color: var(--text-muted); font-size: 0.8rem;">MLS IDENTIFIER:</strong><br><code>\${escapeHtml(data.site.scope_value || 'Market')}</code></div>
                    </div>
                \`;
            }

            renderDomains(data.domains || []);
            if (data.branding) {
                document.getElementById('brandDisplayName').value = data.branding.display_name || '';
                document.getElementById('brandBrokerage').value = data.branding.brokerage || '';
                document.getElementById('brandPrimaryColor').value = data.branding.primary_color || '';
                document.getElementById('brandSecondaryColor').value = data.branding.secondary_color || '';
                document.getElementById('brandLogoUrl').value = data.branding.logo_url || '';
                document.getElementById('brandPhotoUrl').value = data.branding.agent_photo_url || '';
            }

            if (data.site) {
                memberSiteKey = data.site.site_key || 'demo-ccor';
                memberAgentMlsId = data.site.scope_value || '';
                const agentInput = document.getElementById('builderAgentId');
                if (agentInput && !agentInput.value && memberAgentMlsId) {
                    agentInput.value = memberAgentMlsId;
                }
            }

            if (data.embed?.servingHost) {
                memberServingHost = data.embed.servingHost;
            }

            const scriptUrl = memberServingHost + '/embed.js?v=2026.12.03.5';
            if (data.embed?.searchRedirectUrl) document.getElementById('builderRedirect').value = data.embed.searchRedirectUrl;
            if (data.embed?.snippets) {
                document.getElementById('embedSearchCode').innerText = data.embed.snippets.search?.htmlSnippet || '';
                document.getElementById('embedBarCode').innerText = data.embed.snippets.search_bar?.htmlSnippet || '';
                document.getElementById('embedOhCode').innerText = data.embed.snippets.open_houses?.htmlSnippet || '';
                const featEl = document.getElementById('embedFeaturedCode');
                if (featEl) {
                    featEl.innerText = data.embed.snippets.featured_agent?.htmlSnippet || ('<!-- CCOR IDX Agent Featured Listings Widget -->\\n<div id="sneak-idx-featured" data-site="' + memberSiteKey + '" data-widget="search" data-featured="true" style="width:100%;max-width:100%;"></div>\\n<script src="' + scriptUrl + '" data-site="' + memberSiteKey + '" data-widget="search" data-featured="true" data-target="#sneak-idx-featured" async defer><' + '/script>');
                }
                const landingEl = document.getElementById('embedLandingCode');
                if (landingEl) {
                    landingEl.innerText = data.embed.snippets.landing_page?.htmlSnippet || ('<!-- CCOR IDX Route Landing Page Widget -->\\n<div id="sneak-idx-landing" data-site="' + memberSiteKey + '" data-widget="search" data-route-mode="auto" style="width:100%;max-width:100%;"></div>\\n<script src="' + scriptUrl + '" data-site="' + memberSiteKey + '" data-widget="search" data-route-mode="auto" data-target="#sneak-idx-landing" async defer><' + '/script>');
                }
            }

            updateCustomEmbedCode();
            renderBilling(data.billing);
        }

        let memberSiteKey = 'demo-ccor';
        let memberServingHost = 'https://sneak-idx-worker-staging.bonitaspringsrealtors.workers.dev';
        let memberAgentMlsId = '';

        function selectPreset(type) {
            const wType = document.getElementById('builderWidgetType');
            const agentInput = document.getElementById('builderAgentId');
            const cityInput = document.getElementById('builderCity');
            const minPInput = document.getElementById('builderMinPrice');
            const maxPInput = document.getElementById('builderMaxPrice');
            const propTypeInput = document.getElementById('builderPropType');
            const ohCheck = document.getElementById('builderOpenHouses');
            const routeCheck = document.getElementById('builderRouteMode');
            const headingInput = document.getElementById('builderHeading');

            if (type === 'featured') {
                if (wType) wType.value = 'featured';
                if (agentInput && !agentInput.value) agentInput.value = memberAgentMlsId || '633942';
                if (cityInput) cityInput.value = '';
                if (minPInput) minPInput.value = '';
                if (maxPInput) maxPInput.value = '';
                if (ohCheck) ohCheck.checked = false;
                if (headingInput) headingInput.value = '';
            } else if (type === 'openhouses') {
                if (wType) wType.value = 'openhouses';
                if (ohCheck) ohCheck.checked = true;
                if (headingInput) headingInput.value = 'Upcoming Open Houses';
            } else if (type === 'landing') {
                if (wType) wType.value = 'landing';
                if (cityInput && !cityInput.value) cityInput.value = 'Fort Myers Beach';
                if (minPInput && !minPInput.value) minPInput.value = '350000';
                if (maxPInput && !maxPInput.value) maxPInput.value = '500000';
                if (routeCheck) routeCheck.checked = true;
                if (headingInput) headingInput.value = 'Homes for Sale in Fort Myers Beach, FL $350,000 to $500,000';
            } else {
                if (wType) wType.value = 'search';
                if (cityInput) cityInput.value = '';
                if (minPInput) minPInput.value = '';
                if (maxPInput) maxPInput.value = '';
                if (ohCheck) ohCheck.checked = false;
                if (headingInput) headingInput.value = '';
            }
            updateCustomEmbedCode();
        }

        function updateCustomEmbedCode() {
            const wType = document.getElementById('builderWidgetType')?.value || 'search';
            const agent = document.getElementById('builderAgentId')?.value?.trim();
            const city = document.getElementById('builderCity')?.value?.trim();
            const propType = document.getElementById('builderPropType')?.value;
            const minPrice = document.getElementById('builderMinPrice')?.value?.trim();
            const maxPrice = document.getElementById('builderMaxPrice')?.value?.trim();
            const openHouses = document.getElementById('builderOpenHouses')?.checked;
            const routeMode = document.getElementById('builderRouteMode')?.checked;
            const heading = document.getElementById('builderHeading')?.value?.trim();
            const pinOwn = document.getElementById('builderPinOwn')?.checked;
            const pinAgents = document.getElementById('builderPinAgents')?.value?.trim();
            const pinListings = document.getElementById('builderPinListings')?.value?.trim();

            const scriptUrl = memberServingHost + '/embed.js?v=2026.12.03.5';
            const containerId = wType === 'lead-capture' ? 'sneak-idx-contact' : wType === 'grid' ? 'sneak-idx-grid' : wType === 'quick-search' ? 'sneak-idx-search-bar' : 'sneak-idx-' + (wType === 'featured' ? 'featured' : (wType === 'openhouses' ? 'open-houses' : (wType === 'landing' ? 'landing' : 'search')));

            let dataAttrs = 'data-site="' + escapeHtml(memberSiteKey) + '" data-widget="search" data-target="#' + containerId + '"';
            let divAttrs = 'id="' + containerId + '" data-site="' + escapeHtml(memberSiteKey) + '" data-widget="search"';

            document.getElementById('builderRedirectGroup').style.display = wType === 'quick-search' ? 'block' : 'none';
            if (wType === 'lead-capture') {
                dataAttrs = dataAttrs.replace('data-widget="search"', 'data-widget="lead-capture"');
                divAttrs = divAttrs.replace('data-widget="search"', 'data-widget="lead-capture"');
            }
            if (wType === 'grid') {
                dataAttrs += ' data-layout="grid"';
                divAttrs += ' data-layout="grid"';
            }
            if (wType === 'quick-search') {
                const redirect = document.getElementById('builderRedirect').value.trim();
                dataAttrs = dataAttrs.replace('data-widget="search"', 'data-widget="quick-search"');
                divAttrs = divAttrs.replace('data-widget="search"', 'data-widget="quick-search"');
                if (redirect) {
                    dataAttrs += ' data-redirect-url="' + escapeHtml(redirect) + '"';
                    divAttrs += ' data-redirect-url="' + escapeHtml(redirect) + '"';
                }
            }
            if (wType === 'featured') {
                dataAttrs += ' data-featured="true"';
                divAttrs += ' data-featured="true"';
            }
            if (agent) {
                dataAttrs += ' data-agent="' + escapeHtml(agent) + '"';
                divAttrs += ' data-agent="' + escapeHtml(agent) + '"';
            }
            if (city) {
                dataAttrs += ' data-city="' + escapeHtml(city) + '"';
                divAttrs += ' data-city="' + escapeHtml(city) + '"';
            }
            if (propType) {
                dataAttrs += ' data-property-type="' + escapeHtml(propType) + '"';
                divAttrs += ' data-property-type="' + escapeHtml(propType) + '"';
            }
            if (minPrice) {
                dataAttrs += ' data-min-price="' + escapeHtml(minPrice) + '"';
                divAttrs += ' data-min-price="' + escapeHtml(minPrice) + '"';
            }
            if (maxPrice) {
                dataAttrs += ' data-max-price="' + escapeHtml(maxPrice) + '"';
                divAttrs += ' data-max-price="' + escapeHtml(maxPrice) + '"';
            }
            if (openHouses || wType === 'openhouses') {
                dataAttrs += ' data-open-houses="true"';
                divAttrs += ' data-open-houses="true"';
            }
            if (routeMode) {
                dataAttrs += ' data-route-mode="auto"';
                divAttrs += ' data-route-mode="auto"';
            }
            if (heading) {
                dataAttrs += ' data-heading="' + escapeHtml(heading) + '"';
                divAttrs += ' data-heading="' + escapeHtml(heading) + '"';
            }
            if (pinOwn) {
                dataAttrs += ' data-pin-own="true"';
                divAttrs += ' data-pin-own="true"';
            }
            if (pinAgents) {
                dataAttrs += ' data-pin-agents="' + escapeHtml(pinAgents) + '"';
                divAttrs += ' data-pin-agents="' + escapeHtml(pinAgents) + '"';
            }
            if (pinListings) {
                dataAttrs += ' data-pin-listings="' + escapeHtml(pinListings) + '"';
                divAttrs += ' data-pin-listings="' + escapeHtml(pinListings) + '"';
            }

            const code = '<!-- CCOR IDX Real Estate Widget -->\\n<div ' + divAttrs + ' style="width:100%;max-width:100%;"></div>\\n<script src="' + scriptUrl + '" ' + dataAttrs + ' async defer><' + '/script>';
            const box = document.getElementById('customGeneratedSnippet');
            if (box) box.innerText = code;
        }

        function switchTab(tabId) {
            document.querySelectorAll('.tab-pane').forEach(p => p.style.display = 'none');
            document.querySelectorAll('.nav-item').forEach(i => {
                i.classList.remove('active');
                i.removeAttribute('aria-current');
            });
            const targetPane = document.getElementById('tab-' + tabId);
            if (targetPane) targetPane.style.display = 'block';
            const nav = document.querySelector('.nav-item[data-tab="' + tabId + '"]');
            if (nav) {
                nav.classList.add('active');
                nav.setAttribute('aria-current','page');
                const group = nav.closest('details');
                if (group) group.open = true;
            }

            if (tabId === 'website-editor') {
                window.loadWebsiteEditor();
            } else if (tabId === 'listing-pages') {
                window.loadListingPages();
            } else if (tabId === 'contacts') {
                if (typeof window.loadIdxContacts === 'function') window.loadIdxContacts();
                else document.getElementById('idxContacts').textContent = 'Contacts could not start. Reload to try again.';
            } else if (tabId === 'assistant') {
                window.loadWebsiteAssistant('/api/member/assistant');
            } else if (tabId === 'clients') {
                loadClients(1);
            } else if (tabId === 'leads') {
                loadLeads();
            }
        }

        // --- Clients Management (Phase 7.3C2B) ---
        function debounceClientSearch() {
            clearTimeout(clientSearchTimer);
            clientSearchTimer = setTimeout(() => {
                loadClients(1);
            }, 300);
        }

        async function loadClients(page = 1) {
            clientCurrentPage = page;
            const search = document.getElementById('clientSearchInput')?.value || '';
            const sort = document.getElementById('clientSortSelect')?.value || 'recently_active';
            const tbody = document.getElementById('clientsTableBody');

            tbody.innerHTML = '<tr><td colspan="8" style="text-align: center; color: var(--text-muted); padding: 24px;">Loading clients...</td></tr>';

            try {
                const res = await fetch(\`/api/member/clients?search=\${encodeURIComponent(search)}&sort=\${encodeURIComponent(sort)}&page=\${page}&limit=20\`);
                if (!res.ok) throw new Error('Failed to fetch clients');

                const data = await res.json();
                clientTotalPages = data.totalPages || 1;

                if (!data.clients || data.clients.length === 0) {
                    tbody.innerHTML = '<tr><td colspan="8" style="text-align: center; color: var(--text-muted); padding: 32px;">No authenticated clients found.</td></tr>';
                } else {
                    tbody.innerHTML = data.clients.map(c => \`
                        <tr>
                            <td>
                                <strong>\${escapeHtml(c.email)}</strong>
                                <div style="font-size: 0.75rem; color: var(--text-muted);">ID: \${escapeHtml(c.id)}</div>
                            </td>
                            <td>\${escapeHtml(c.siteName)}</td>
                            <td><span class="badge \${c.status === 'active' ? 'badge-success' : 'badge-danger'}">\${escapeHtml(c.status)}</span></td>
                            <td>\${formatRelativeDate(c.lastActivityAt)}</td>
                            <td><strong>\${c.savedHomesCount}</strong></td>
                            <td><strong>\${c.savedSearchesCount}</strong> \${c.alertsCount > 0 ? '<span class="badge badge-info" style="font-size: 0.65rem; padding: 2px 6px;">' + c.alertsCount + ' Alert</span>' : ''}</td>
                            <td><strong>\${c.inquiriesCount}</strong></td>
                            <td>
                                <button class="btn btn-secondary btn-sm" onclick="openClientDetail('\${escapeHtml(c.id)}')">
                                    View Activity
                                </button>
                            </td>
                        </tr>
                    \`).join('');
                }

                // Update pagination controls
                document.getElementById('clientPageInfo').textContent = \`Page \${data.page} of \${clientTotalPages} (\${data.total} clients)\`;
                document.getElementById('clientPrevBtn').disabled = (data.page <= 1);
                document.getElementById('clientNextBtn').disabled = (data.page >= clientTotalPages);

            } catch (err) {
                tbody.innerHTML = '<tr><td colspan="8" style="text-align: center; color: var(--danger); padding: 24px;">Error loading clients.</td></tr>';
            }
        }

        function changeClientPage(delta) {
            const newPage = clientCurrentPage + delta;
            if (newPage >= 1 && newPage <= clientTotalPages) {
                loadClients(newPage);
            }
        }

        // Client Detail Modal
        async function openClientDetail(consumerId) {
            activeClientId = consumerId;
            const modal = document.getElementById('clientDetailModal');
            modal.classList.add('open');

            document.getElementById('clientDetailEmail').textContent = 'Loading client...';
            document.getElementById('clientActivityTimeline').innerHTML = '<div style="color: var(--text-muted);">Loading activity ledger...</div>';
            document.getElementById('clientSavedHomesGrid').innerHTML = '<div style="color: var(--text-muted);">Loading saved homes...</div>';
            document.getElementById('clientSavedSearchesList').innerHTML = '<div style="color: var(--text-muted);">Loading saved searches...</div>';
            document.getElementById('clientInquiriesList').innerHTML = '<div style="color: var(--text-muted);">Loading inquiries...</div>';

            switchClientSubtab('activity');

            try {
                const [detailRes, activityRes] = await Promise.all([
                    fetch(\`/api/member/clients/\${encodeURIComponent(consumerId)}\`),
                    fetch(\`/api/member/clients/\${encodeURIComponent(consumerId)}/activity?limit=50\`)
                ]);

                if (!detailRes.ok) throw new Error('Client not found');
                const detailData = await detailRes.json();
                const activityData = activityRes.ok ? await activityRes.json() : { events: [] };

                // Populate Header & Engagement Counters
                const c = detailData.client;
                document.getElementById('clientDetailEmail').textContent = c.email;
                document.getElementById('clientDetailStatusBadge').textContent = c.status.toUpperCase();
                document.getElementById('clientDetailStatusBadge').className = 'badge ' + (c.status === 'active' ? 'badge-success' : 'badge-danger');
                document.getElementById('clientDetailMeta').textContent = \`Registered \${formatRelativeDate(c.createdAt)} on \${c.siteName} • Last Active: \${formatRelativeDate(c.lastActivityAt)}\`;

                document.getElementById('clientDetailSavedHomesCount').textContent = detailData.engagement.savedHomesCount || 0;
                document.getElementById('clientDetailSavedSearchesCount').textContent = detailData.engagement.savedSearchesCount || 0;
                document.getElementById('clientDetailAlertsCount').textContent = detailData.engagement.alertsCount || 0;
                document.getElementById('clientDetailInquiriesCount').textContent = detailData.engagement.inquiriesCount || 0;

                // Render Timeline
                renderClientTimeline(activityData.events || []);

                // Render Saved Homes
                renderClientSavedHomes(detailData.savedHomes || []);

                // Render Saved Searches
                renderClientSavedSearches(detailData.savedSearches || []);

                // Render Inquiries
                renderClientInquiries(detailData.inquiries || []);

            } catch (err) {
                alert('Failed to load client details.');
                closeClientDetail();
            }
        }

        function closeClientDetail() {
            document.getElementById('clientDetailModal').classList.remove('open');
            activeClientId = null;
        }

        function switchClientSubtab(tab) {
            document.querySelectorAll('.client-subtab-pane').forEach(p => p.style.display = 'none');
            document.querySelectorAll('.subtab-btn').forEach(b => b.classList.remove('active'));
            const target = document.getElementById('clientSubtab-' + tab);
            if (target) target.style.display = 'block';
            if (event && event.currentTarget) event.currentTarget.classList.add('active');
        }

        function renderClientTimeline(events) {
            const container = document.getElementById('clientActivityTimeline');
            if (!events.length) {
                container.innerHTML = '<div style="color: var(--text-muted); padding: 16px 0;">No activity events recorded for this buyer yet.</div>';
                return;
            }

            const eventLabels = {
                listing_view: { label: 'Viewed Property', icon: '👁️', color: 'var(--accent-primary)' },
                favorite_added: { label: 'Saved Home to Favorites', icon: '❤️', color: 'var(--danger)' },
                favorite_removed: { label: 'Removed Home from Favorites', icon: '💔', color: 'var(--text-muted)' },
                saved_search_created: { label: 'Created Saved Search', icon: '🔍', color: 'var(--purple)' },
                saved_search_updated: { label: 'Updated Saved Search', icon: '✏️', color: 'var(--purple)' },
                saved_search_deleted: { label: 'Deleted Saved Search', icon: '🗑️', color: 'var(--text-muted)' },
                alert_enabled: { label: 'Enabled Email Alerts', icon: '🔔', color: 'var(--success)' },
                alert_frequency_changed: { label: 'Changed Alert Frequency', icon: '🎛️', color: 'var(--warning)' },
                alert_disabled: { label: 'Disabled Email Alerts', icon: '🔕', color: 'var(--text-muted)' },
                inquiry_submitted: { label: 'Submitted Property Inquiry', icon: '✉️', color: 'var(--success)' }
            };

            container.innerHTML = events.map(e => {
                const conf = eventLabels[e.type] || { label: e.type, icon: '•', color: 'var(--accent-primary)' };
                let extraHtml = '';

                if (e.listing) {
                    const priceFmt = e.listing.price ? '$' + Number(e.listing.price).toLocaleString() : '';
                    extraHtml = \`
                        <div class="mini-listing-card">
                            <img src="\${escapeHtml(e.listing.primaryPhoto || '')}" class="mini-listing-img" alt="Listing" onerror="this.style.display='none'">
                            <div class="mini-listing-info">
                                <div class="mini-listing-price">\${escapeHtml(priceFmt)}</div>
                                <div class="mini-listing-addr">\${escapeHtml(e.listing.address || 'Address Undisclosed')}\${e.listing.city ? ', ' + escapeHtml(e.listing.city) : ''}</div>
                            </div>
                        </div>
                    \`;
                } else if (e.listingKey) {
                    extraHtml = \`
                        <div style="font-size: 0.8rem; color: var(--text-muted); margin-top: 4px;">
                            Listing Key: <code>\${escapeHtml(e.listingKey)}</code> (Property no longer available or off-market)
                        </div>
                    \`;
                }

                if (e.searchName) {
                    extraHtml += \`
                        <div style="font-size: 0.85rem; color: var(--text-secondary); margin-top: 4px;">
                            Search: <strong>\${escapeHtml(e.searchName)}</strong>
                        </div>
                    \`;
                }

                if (e.metadata?.frequency) {
                    extraHtml += \`
                        <div style="margin-top: 4px;">
                            <span class="badge badge-info">Frequency: \${escapeHtml(e.metadata.frequency.toUpperCase())}</span>
                        </div>
                    \`;
                }

                return \`
                    <div class="timeline-item">
                        <div class="timeline-marker" style="border-color: \${conf.color};">\${conf.icon}</div>
                        <div class="timeline-content">
                            <div class="timeline-meta">
                                <span>\${formatRelativeDate(e.createdAt)}</span>
                                <span class="badge badge-info" style="font-size: 0.65rem;">\${escapeHtml(e.type)}</span>
                            </div>
                            <div class="timeline-title">\${escapeHtml(conf.label)}</div>
                            \${extraHtml}
                        </div>
                    </div>
                \`;
            }).join('');
        }

        function renderClientSavedHomes(homes) {
            const grid = document.getElementById('clientSavedHomesGrid');
            if (!homes.length) {
                grid.innerHTML = '<div style="color: var(--text-muted); grid-column: 1 / -1; padding: 16px 0;">No saved homes.</div>';
                return;
            }

            grid.innerHTML = homes.map(h => {
                if (h.unavailable) {
                    return \`
                        <div class="property-grid-card">
                            <div style="height: 130px; background: #1e293b; display: flex; align-items: center; justify-content: center; color: var(--text-muted); font-size: 0.8rem; padding: 12px; text-align: center;">
                                Property no longer available
                            </div>
                            <div class="property-grid-body">
                                <div style="font-size: 0.75rem; color: var(--text-muted);">MLS: \${escapeHtml(h.listingKey)}</div>
                                <div style="font-size: 0.75rem; color: var(--text-muted); margin-top: 4px;">Saved: \${formatRelativeDate(h.createdAt)}</div>
                            </div>
                        </div>
                    \`;
                }

                const price = h.price ? '$' + Number(h.price).toLocaleString() : '$0';
                return \`
                    <div class="property-grid-card">
                        <img src="\${escapeHtml(h.primaryPhoto || '')}" alt="Property" onerror="this.onerror=null;this.removeAttribute('src');this.style.background='#1e293b';">
                        <div class="property-grid-body">
                            <div style="font-weight: 800; font-size: 1rem; color: var(--text-primary);">\${escapeHtml(price)}</div>
                            <div style="font-size: 0.8rem; color: var(--text-secondary); margin-top: 2px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis;">
                                \${escapeHtml(h.address)}\${h.city ? ', ' + escapeHtml(h.city) : ''}
                            </div>
                            <div style="font-size: 0.75rem; color: var(--text-muted); margin-top: 6px;">
                                \${h.bedrooms ? h.bedrooms + ' Beds • ' : ''}\${h.bathrooms ? h.bathrooms + ' Baths • ' : ''}\${h.livingArea ? Number(h.livingArea).toLocaleString() + ' sqft' : ''}
                            </div>
                            <div style="font-size: 0.7rem; color: var(--text-muted); margin-top: 6px; border-top: 1px solid var(--border-subtle); padding-top: 6px;">
                                Saved \${formatRelativeDate(h.createdAt)}
                            </div>
                        </div>
                    </div>
                \`;
            }).join('');
        }

        function renderClientSavedSearches(searches) {
            const list = document.getElementById('clientSavedSearchesList');
            if (!searches.length) {
                list.innerHTML = '<div style="color: var(--text-muted); padding: 16px 0;">No saved searches.</div>';
                return;
            }

            list.innerHTML = searches.map(s => \`
                <div style="background: var(--bg-base); border: 1px solid var(--border-subtle); border-radius: var(--radius-md); padding: 14px 16px; margin-bottom: 12px; display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 10px;">
                    <div>
                        <div style="font-weight: 700; font-size: 0.95rem;">\${escapeHtml(s.name)}</div>
                        <div style="font-size: 0.75rem; color: var(--text-muted); margin-top: 4px;">Created: \${formatRelativeDate(s.createdAt)} • Updated: \${formatRelativeDate(s.updatedAt)}</div>
                    </div>
                    <div>
                        <span class="badge \${s.alertEnabled ? 'badge-success' : 'badge-warning'}">
                            Alert: \${escapeHtml(s.alertFrequency.toUpperCase())}
                        </span>
                    </div>
                </div>
            \`).join('');
        }

        function renderClientInquiries(inquiries) {
            const list = document.getElementById('clientInquiriesList');
            if (!inquiries.length) {
                list.innerHTML = '<div style="color: var(--text-muted); padding: 16px 0;">No inquiries recorded.</div>';
                return;
            }

            list.innerHTML = inquiries.map(inq => \`
                <div style="background: var(--bg-base); border: 1px solid var(--border-subtle); border-radius: var(--radius-md); padding: 14px 16px; margin-bottom: 12px;">
                    <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px; font-size: 0.8rem; color: var(--text-muted);">
                        <span>\${formatRelativeDate(inq.createdAt)}</span>
                        \${inq.listingKey ? '<span>Listing: <code>' + escapeHtml(inq.listingKey) + '</code></span>' : ''}
                    </div>
                    <div style="font-weight: 600; font-size: 0.9rem; margin-bottom: 4px;">\${escapeHtml(inq.name || 'Client')}\${inq.phone ? ' • ' + escapeHtml(inq.phone) : ''}</div>
                    <div style="font-size: 0.85rem; color: var(--text-secondary); background: var(--bg-surface); padding: 10px; border-radius: var(--radius-sm); margin-top: 8px; line-height: 1.4;">
                        \${escapeHtml(inq.message || 'No message provided.')}
                    </div>
                </div>
            \`).join('');
        }

        // --- Other Portal Sections ---
        async function loadLeads() {
            const tbody = document.getElementById('leadsTableBody');
            tbody.innerHTML = '<tr><td colspan="5" style="text-align: center; color: var(--text-muted); padding: 24px;">Loading leads...</td></tr>';
            try {
                const res = await fetch('/api/member/leads');
                const data = await res.json();
                if (!data.leads || !data.leads.length) {
                    tbody.innerHTML = '<tr><td colspan="5" style="text-align: center; color: var(--text-muted); padding: 32px;">No leads captured yet.</td></tr>';
                    return;
                }
                tbody.innerHTML = data.leads.map(l => \`
                    <tr>
                        <td><strong>\${escapeHtml(l.name || 'Anonymous')}</strong></td>
                        <td>\${escapeHtml(l.email || '-')}</td>
                        <td>\${escapeHtml(l.phone || '-')}</td>
                        <td><code>\${escapeHtml(l.listing_key || 'General')}</code></td>
                        <td>\${formatRelativeDate(l.created_at)}</td>
                    </tr>
                \`).join('');
            } catch {
                tbody.innerHTML = '<tr><td colspan="5" style="text-align: center; color: var(--danger); padding: 24px;">Failed to load leads.</td></tr>';
            }
        }

        function renderDomains(domains) {
            const tbody = document.getElementById('domainsTableBody');
            if (!domains.length) {
                tbody.innerHTML = '<tr><td colspan="4" style="color: var(--text-muted);">No domains configured yet.</td></tr>';
                return;
            }
            tbody.innerHTML = domains.map(d => \`
                <tr>
                    <td><strong>\${escapeHtml(d.domain)}</strong></td>
                    <td>\${d.verified ? '<span class="badge badge-success">Verified</span>' : '<span class="badge badge-warning">Pending Admin Verification</span>'}</td>
                    <td>\${d.created_at || '-'}</td>
                    <td><button class="btn btn-danger btn-sm" onclick="deleteDomain('\${escapeHtml(d.id)}')">Remove</button></td>
                </tr>
            \`).join('');
        }

        function renderBilling(billing) {
            const div = document.getElementById('billingDetails');
            const status = billing?.status || 'missing';
            const statusLabel = billing?.statusLabel || 'Not Configured — Contact CCOR';
            const plan = (billing?.plan || currentAccount?.account?.plan || 'pro').toUpperCase();
            
            div.innerHTML = \`
                <p style="margin-bottom: 8px;"><strong>Subscription Administrator:</strong> CCOR / GrowthZone</p>
                <p style="margin-bottom: 8px;"><strong>Current Plan:</strong> \${escapeHtml(plan)}</p>
                <p style="margin-bottom: 8px;"><strong>Service Status:</strong> <span class="badge \${status === 'active' ? 'badge-success' : (status === 'grace' || status === 'delinquent' ? 'badge-warning' : 'badge-danger')}">\${escapeHtml(statusLabel)}</span></p>
                <p style="margin-bottom: 16px;"><strong>Billing Schedule:</strong> Recurring on the 1st of each month.</p>
                <p style="color: var(--text-muted); font-size: 0.875rem; line-height: 1.5;">
                    Your CCOR IDX Plug-in subscription is administered directly by Coconut Coast Organization of REALTORS® through GrowthZone. To view past statements or update your payment method, click below to open GrowthZone.
                </p>
            \`;
        }

        document.getElementById('addDomainForm').addEventListener('submit', async (e) => {
            e.preventDefault();
            const domain = document.getElementById('newDomainInput').value;
            const res = await fetch('/api/member/domains', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json', 'Origin': window.location.origin },
                body: JSON.stringify({ domain })
            });
            if (res.status === 201) {
                window.location.reload();
            } else {
                const err = await res.json();
                alert(err.message || 'Failed to add domain');
            }
        });

        async function deleteDomain(id) {
            if (!confirm('Remove this domain?')) return;
            const res = await fetch('/api/member/domains/' + id, {
                method: 'DELETE',
                headers: { 'Origin': window.location.origin }
            });
            if (res.ok) window.location.reload();
        }

        document.getElementById('brandingForm').addEventListener('submit', async (e) => {
            e.preventDefault();
            const body = {
                display_name: document.getElementById('brandDisplayName').value,
                brokerage: document.getElementById('brandBrokerage').value,
                primary_color: document.getElementById('brandPrimaryColor').value,
                secondary_color: document.getElementById('brandSecondaryColor').value,
                logo_url: document.getElementById('brandLogoUrl').value,
                agent_photo_url: document.getElementById('brandPhotoUrl').value
            };
            const res = await fetch('/api/member/branding', {
                method: 'PUT',
                headers: { 'Content-Type': 'application/json', 'Origin': window.location.origin },
                body: JSON.stringify(body)
            });
            if (res.ok) alert('Branding saved successfully!');
        });

        async function copySnippet(elemId) {
            const text = document.getElementById(elemId).innerText;
            try {
                await navigator.clipboard.writeText(text);
                alert('HTML embed snippet copied to clipboard!');
            } catch {
                alert('Clipboard unavailable. Select and copy the HTML code above.');
            }
        }

        async function logout() {
            await fetch('/api/member/auth/logout', {
                method: 'POST',
                headers: { 'Origin': window.location.origin }
            });
            window.location.reload();
        }

        init();
    </script>
<script>${listingPagesScript}</script>
<script>${websiteEditorScript}</script>
</body>
</html>`;
}
