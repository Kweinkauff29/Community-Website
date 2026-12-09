import { websiteSections, websiteSectionsFor } from '../sneak-shared/website-customization.js';

const imageField = (name, title) => `<label>${title}<input name="${name}" type="url" placeholder="https://…"></label>
<label class="website-upload">Or upload an image<input type="file" accept="image/jpeg,image/png,image/webp" data-image-field="${name}"></label>`;
const field = (name, title, max) => `<label>${title}<input name="${name}" maxlength="${max}"></label>`;
const area = (name, title, max) => `<label class="website-wide">${title}<textarea name="${name}" rows="4" maxlength="${max}"></textarea></label>`;

export const websiteEditorMarkup = `
<section id="tab-website-editor" class="tab-pane" style="display:none">
  <div class="panel website-editor">
    <h2>Website editor</h2>
    <p>Manage the design and content for your hosted IDX website.</p>
    <label id="website-site-label" hidden>Website <select id="website-site"></select></label>
    <p id="website-editor-status" role="status" aria-live="polite"></p>
    <button type="button" id="website-retry" class="btn btn-secondary" hidden>Try again</button>
    <form id="website-editor-form" hidden>
      <fieldset id="website-edit-fields">
      <details open><summary>Template and branding</summary><div class="website-field-grid">
        <label>Website template<select name="template_key"><option value="essential">Essential</option><option value="coastal">Coastal</option><option value="brokerage">Brokerage</option></select></label>
        ${field('site_title','Website name',120)}
        ${field('display_name','Agent or team name',120)}
        ${field('brokerage','Brokerage name',120)}
        ${imageField('logo_url','Brokerage logo URL')}
        ${imageField('agent_photo_url','Agent headshot URL')}
      </div><p>Logo and headshot changes also apply to IDX widgets using this website’s branding.</p></details>
      <details><summary>Homepage and about</summary><div class="website-field-grid">
        ${field('hero_heading','Homepage headline',140)}
        ${field('tagline','Tagline',200)}
        ${area('hero_subheading','Homepage introduction',600)}
        ${imageField('hero_image_url','Homepage photo URL')}
        ${field('about_heading','About heading',140)}
        ${area('about_body','About your business',8000)}
        ${imageField('about_image_url','About photo URL')}
        ${area('contact_cta_text','Contact page introduction',800)}
      </div></details>
      <details><summary>Featured listings</summary>
        <p>Choose up to six eligible active listings. The order below is the display order. Leave the list empty to show recent listings automatically.</p>
        <div id="website-featured"></div>
        <label>Find by MLS number, address, or city <input type="search" id="website-listing-query" maxlength="100"></label>
        <button type="button" id="website-listing-search" class="btn btn-secondary">Find listings</button>
        <div id="website-listing-results" aria-live="polite"></div>
      </details>
      <details><summary>Team members</summary>
        <p>Add names, roles, headshots, and short bios for the Team section.</p>
        <div id="website-team"></div><button type="button" data-website-add="team" class="btn btn-secondary">Add team member</button>
      </details>
      <details><summary>Photos and videos</summary>
        <p>Upload JPEG, PNG, or WebP images up to 5 MB. Use a YouTube, Vimeo, MP4, or WebM link for a video.</p>
        <div id="website-media"></div><button type="button" data-website-add="media" class="btn btn-secondary">Add photo or video</button>
      </details>
      <details><summary>Custom sections</summary>
        <p>Add a section for a service, announcement, neighborhood guide, or other content you want to feature.</p>
        <div id="website-highlights"></div><button type="button" data-website-add="highlights" class="btn btn-secondary">Add custom section</button>
      </details>
      <details><summary>Homepage section order</summary>
        <p>Choose what appears on the homepage and move sections up or down.</p>
        <ol id="website-sections"></ol>
        <button type="button" id="website-reset-order" class="btn btn-secondary">Restore template order</button>
      </details>
      <details><summary>Search and footer text</summary><div class="website-field-grid">
        ${field('seo_title','Search result title',160)}
        ${area('seo_description','Search result description',300)}
        ${area('footer_text','Website footer',300)}
      </div></details>
      </fieldset>
      <div class="website-editor-actions">
        <button type="submit" id="website-save" class="btn btn-primary">Save website</button>
        <a id="website-preview" class="btn btn-secondary" target="_blank" rel="noopener noreferrer" hidden>Preview saved website</a>
      </div>
      <p id="website-publication-note"></p>
    </form>
  </div>
</section>
<style>
.website-editor p{margin:.45rem 0 .65rem;max-width:70ch}
.website-editor :is(input:not([type=checkbox]),textarea,select){display:block;width:100%;padding:.5rem .6rem;border:1px solid var(--border-strong);border-radius:5px;background:var(--bg-surface);color:var(--text-primary);font:inherit}
.website-editor fieldset{border:0;padding:0;margin:0;min-width:0}
.website-editor [hidden]{display:none!important}
.website-editor details{border:1px solid var(--border-strong);border-radius:8px;padding:.85rem 1rem;margin-bottom:.75rem}
.website-editor summary{font-weight:750;cursor:pointer}
.website-editor details[open] summary{margin-bottom:.7rem}
.website-field-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,250px),1fr));gap:.65rem .9rem}
.website-field-grid label{min-width:0;font-weight:650}
.website-wide{grid-column:1/-1}
.website-editor .website-upload{font-size:.875rem}
.website-editor input[type=file]{font-size:.875rem}
.website-image-preview{display:block;max-width:100%;max-height:100px;margin-top:.45rem;object-fit:contain}
.website-entry{padding:.65rem;margin:.55rem 0;border:1px solid var(--border-strong);border-radius:6px;background:var(--bg-surface-elevated)}
.website-entry button{margin-top:.45rem}
.website-row{display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:.3rem .7rem;padding:.35rem 0;border-bottom:1px solid var(--border-subtle)}
.website-row span{overflow-wrap:anywhere}
.website-row .btn{min-height:35px;padding:.25rem .45rem}
.website-row-actions,.website-editor-actions{display:flex;flex-wrap:wrap;gap:.4rem}
.website-editor-actions{margin-top:.8rem}
#website-listing-results{margin-top:.45rem}
#website-sections{margin:0 0 .5rem;padding:0}
#website-editor-status{min-height:1.6em;font-weight:650}
</style>`;

export const websiteEditorScript = `
(() => {
    const endpoint = '/api/member/website/editor';
    const sectionLabels = ${JSON.stringify(websiteSections)};
    const defaultOrders = ${JSON.stringify(Object.fromEntries(['essential','coastal','brokerage'].map(theme=>[theme,websiteSectionsFor(theme)])))};
    const id = name => document.getElementById('website-' + name);
    const form = id('editor-form');
    const status = id('editor-status');
    let current;
    let dirty = false;
    let saving = false;
    let uploadCount = 0;
    let loadRequest = 0;
    let sectionOrder = [];
    let usesTemplateOrder = true;
    let featured = [];
    let listingResults = [];
    const repeats = {
        team: { limit:16, fields:[['name','Name','text',100],['role','Role','text',100],['photo','Headshot','image'],['bio','Biography','textarea',1400]] },
        media: { limit:16, fields:[['type','Format','select'],['url','Media URL','image'],['caption','Caption or video title','text',300],['alt','Photo description','text',200]] },
        highlights: { limit:8, fields:[['title','Section title','text',120],['body','Section text','textarea',2400],['image','Section image','image'],['linkLabel','Button label','text',80],['url','Button link','url']] }
    };
    const brandingFields = new Set(['display_name','brokerage','logo_url','agent_photo_url']);
    function element(name, text, className) {
        const node = document.createElement(name);
        if (text) node.textContent = text;
        if (className) node.className = className;
        return node;
    }
    function button(label, action, disabled = false) {
        const node = element('button',label,'btn btn-secondary');
        node.type = 'button';
        node.disabled = disabled;
        node.addEventListener('click',action);
        return node;
    }
    function markChanged() {
        dirty = true;
        id('preview').hidden = true;
    }
    function updateBusy() {
        id('save').disabled = saving || uploadCount > 0;
        id('site').disabled = saving || uploadCount > 0;
    }
    async function request(path, options) {
        const response = await fetch(path, options);
        const result = await response.json();
        if (!response.ok) throw Error(result.message || 'The request could not be completed.');
        return result;
    }
    function url(path = '', extra = '') {
        return endpoint + path + '?site=' + encodeURIComponent(current.siteId) + extra;
    }
    async function preview() {
        const target = current.siteId;
        const {previewUrl} = await request(url('/preview'));
        if (target !== current.siteId || dirty) return;
        id('preview').hidden = !previewUrl;
        if (previewUrl) id('preview').href = previewUrl;
    }
    function mediaInput(input, file) {
        const picture = element('img','', 'website-image-preview');
        picture.alt = 'Selected image';
        picture.loading = 'lazy';
        picture.referrerPolicy = 'no-referrer';
        picture.addEventListener('error',()=>{picture.hidden = true;});
        input.after(picture);
        const showPicture = () => {
            let valid = false;
            try { valid = new URL(input.value).protocol === 'https:'; } catch {}
            picture.hidden = !valid;
            if (valid && picture.getAttribute('src') !== input.value) picture.src = input.value;
        };
        input.addEventListener('change',showPicture);
        showPicture();
        file.closest('label').hidden = !current.uploads;
        file.addEventListener('change', async () => {
            const selected = file.files[0];
            if (!selected || !current.writable) return;
            if (selected.size > 5 * 1024 * 1024) {
                status.textContent = 'Choose an image that is 5 MB or smaller.';
                file.value = '';
                return;
            }
            status.textContent = 'Uploading image…';
            file.disabled = true;
            uploadCount++;
            updateBusy();
            try {
                const response = await request(url('/media'), {method:'POST',headers:{'Content-Type':selected.type},body:selected});
                if (input.isConnected) {
                    input.value = response.url;
                    showPicture();
                    markChanged();
                }
                status.textContent = 'Image uploaded. Save the website to apply it.';
            } catch (error) { status.textContent = error.message; }
            finally {
                file.value = '';
                file.disabled = false;
                uploadCount--;
                updateBusy();
            }
        });
    }
    function entry(kind, value = {}) {
        const box = element('div','', 'website-entry');
        box.dataset.entry = kind;
        const grid = element('div','', 'website-field-grid');
        for (const [key,label,type,max] of repeats[kind].fields) {
            const wrapper = element('label',label,type==='textarea'?'website-wide':'');
            const input = element(type==='textarea' || type==='select' ? type : 'input');
            input.dataset.value = key;
            if (type==='select') {
                for (const name of ['photo','video']) {
                    const option = element('option',name==='photo'?'Photo':'Video');
                    option.value = name;
                    input.append(option);
                }
            } else if (type!=='textarea') input.type = type==='image'?'url':type;
            if (max) input.maxLength = max;
            if (['title','name'].includes(key) || kind==='media'&&key==='url') input.required = true;
            input.value = value[key] || (type==='select'?'photo':'');
            wrapper.append(input);
            grid.append(wrapper);
            if (type==='image') {
                const upload = element('label','Or upload an image','website-upload');
                const file = element('input');
                file.type = 'file';
                file.accept = 'image/jpeg,image/png,image/webp';
                upload.append(file);
                grid.append(upload);
                mediaInput(input,file);
                if (kind==='media') {
                    const format = grid.querySelector('[data-value=type]');
                    const update = () => { upload.hidden = !current.uploads || format.value==='video'; };
                    format.addEventListener('change',update);
                    update();
                }
            }
        }
        const moveUp = button('Move up', () => {
            if (!box.previousElementSibling) return;
            box.previousElementSibling.before(box);
            markChanged();
            moveUp.focus();
        },!current.writable);
        const moveDown = button('Move down', () => {
            if (!box.nextElementSibling) return;
            box.nextElementSibling.after(box);
            markChanged();
            moveDown.focus();
        },!current.writable);
        const actions = element('div','', 'website-row-actions');
        actions.append(moveUp,moveDown,button('Remove ' + ({team:'team member',media:'media item',highlights:'section'})[kind],()=>{
            box.remove();
            markChanged();
        },!current.writable));
        box.append(grid,actions);
        return box;
    }
    function collection(kind) {
        return [...id(kind).querySelectorAll('[data-entry]')].map(row=>Object.fromEntries(
            [...row.querySelectorAll('[data-value]')].map(input=>[input.dataset.value,input.value])
        ));
    }
    function move(items, index, direction, render) {
        const next = index + direction;
        [items[index],items[next]] = [items[next],items[index]];
        markChanged();
        render(next);
    }
    function renderSections(focus) {
        id('sections').replaceChildren(...sectionOrder.map((section,index)=>{
            const row = element('li','', 'website-row');
            const label = element('label');
            const checkbox = element('input');
            checkbox.type = 'checkbox';
            checkbox.checked = section.visible;
            checkbox.addEventListener('change',()=>{section.visible = checkbox.checked; usesTemplateOrder = false; markChanged();});
            label.append(checkbox,' ' + sectionLabels[section.id]);
            const actions = element('div','', 'website-row-actions');
            const reorder = direction => {
                usesTemplateOrder = false;
                move(sectionOrder,index,direction,renderSections);
            };
            actions.append(button('Move up',()=>reorder(-1),index===0),
                button('Move down',()=>reorder(1),index===sectionOrder.length-1));
            row.append(label,actions);
            return row;
        }));
        if (Number.isInteger(focus)) id('sections').children[focus]?.querySelector('input')?.focus();
    }
    function listingLabel(row) {
        return [row.UnparsedAddress || 'Address undisclosed',row.City,row.ListingId || row.ListingKey].filter(Boolean).join(' · ');
    }
    function renderListings() {
        id('featured').replaceChildren(...featured.map((row,index)=>{
            const line = element('div','', 'website-row');
            const actions = element('div','', 'website-row-actions');
            actions.append(button('Move up',()=>move(featured,index,-1,renderListings),index===0),
                button('Move down',()=>move(featured,index,1,renderListings),index===featured.length-1),
                button('Remove',()=>{featured.splice(index,1);markChanged();renderListings();}));
            line.append(element('span',listingLabel(row)),actions);
            return line;
        }));
        id('listing-results').replaceChildren(...listingResults.map(row=>{
            const line = element('div','', 'website-row');
            const isSelected = featured.some(selected=>selected.ListingKey===row.ListingKey);
            line.append(element('span',listingLabel(row)),
                button(isSelected?'Selected':'Feature listing',()=>{featured.push(row);markChanged();renderListings();},isSelected || featured.length>=6));
            return line;
        }));
    }
    async function load(site) {
        const seq = ++loadRequest;
        status.textContent = 'Loading website…';
        id('retry').hidden = true;
        form.hidden = true;
        try {
            const data = await request(endpoint + (site ? '?site=' + encodeURIComponent(site) : ''));
            if (seq !== loadRequest) return;
            if (!data.siteId) { status.textContent = 'There is no IDX website on this account yet.'; return; }
            current = data;
            const select = id('site');
            select.replaceChildren(...data.sites.map(row=>{
                const option = element('option',row.site_name);
                option.value = row.id;
                return option;
            }));
            select.value = data.siteId;
            id('site-label').hidden = data.sites.length < 2;
            form.reset();
            for (const input of form.querySelectorAll('[name]')) {
                const source = brandingFields.has(input.name) ? data.branding : data.website;
                if (source?.[input.name] !== undefined && source[input.name] !== null) input.value = source[input.name];
            }
            for(const kind of Object.keys(repeats)) id(kind).replaceChildren(...(data.customization[kind] || []).map(value=>entry(kind,value)));
            const savedOrder = data.customization.sections || [];
            const order = new Map([...savedOrder.map(row=>[row.id,row.visible]),...defaultOrders[form.elements.template_key.value].filter(key=>!savedOrder.some(row=>row.id===key)).map(key=>[key,true])]);
            usesTemplateOrder = !savedOrder.length;
            sectionOrder = [...order].map(([id,visible])=>({id,visible}));
            renderSections();
            featured = (data.customization.featuredListings || []).map(key=>data.featured.find(row=>row.ListingKey===key) ||
                {ListingKey:key,UnparsedAddress:'Unavailable listing'});
            listingResults = [];
            renderListings();
            for (const file of form.querySelectorAll('[data-image-field]')) {
                file.closest('label').hidden = !data.uploads;
                file.onchange = null;
                if (!file.dataset.bound) {
                    mediaInput(form.elements[file.dataset.imageField],file);
                    file.dataset.bound = 'true';
                } else form.elements[file.dataset.imageField].dispatchEvent(new Event('change'));
            }
            dirty = false;
            id('preview').hidden = true;
            id('edit-fields').disabled = !data.writable;
            id('save').hidden = !data.writable;
            id('publication-note').textContent = data.website?.enabled
                ? 'Saved changes appear on the hosted website.'
                : 'This site is available in preview. CCOR manages activation and domain setup.';
            status.textContent = data.writable ? '' : 'You have viewing access. An owner or administrator can save edits.';
            form.hidden = false;
            preview().catch(()=>{});
        } catch (error) {
            if (seq !== loadRequest) return;
            status.textContent = error.message;
            id('retry').hidden = false;
        }
    }
    window.loadWebsiteEditor = () => {
        if (!current) load();
        else if (!dirty) preview().catch(()=>{});
    };
    id('retry').addEventListener('click',()=>load(current?.siteId));
    id('site').addEventListener('change',event=>{
        const next = event.target.value;
        if (dirty && !window.confirm('Switch websites and discard these unsaved edits?')) {
            event.target.value = current.siteId;
        } else load(next);
    });
    form.addEventListener('input',event=>{
        if (event.target.type!=='file' && event.target.id!=='website-listing-query') markChanged();
    });
    form.addEventListener('invalid',event=>{
        const section = event.target.closest('details');
        if (section) section.open = true;
    },true);
    form.elements.template_key.addEventListener('change',()=>{
        if (usesTemplateOrder) {
            sectionOrder = defaultOrders[form.elements.template_key.value].map(id=>({id,visible:true}));
            renderSections();
        }
    });
    id('reset-order').addEventListener('click',()=>{
        usesTemplateOrder = true;
        sectionOrder = defaultOrders[form.elements.template_key.value].map(id=>({id,visible:true}));
        markChanged();
        renderSections();
    });
    for (const control of form.querySelectorAll('[data-website-add]')) {
        control.addEventListener('click',()=>{
            const kind = control.dataset.websiteAdd;
            if (id(kind).children.length >= repeats[kind].limit) {
                status.textContent = 'This section supports up to ' + repeats[kind].limit + ' items.';
                return;
            }
            const row = entry(kind);
            id(kind).append(row);
            row.querySelector('input,select')?.focus();
            markChanged();
        });
    }
    async function searchListings() {
        const site = current.siteId;
        id('listing-results').textContent = 'Searching listings…';
        try {
            const data = await request(url('/listings','&q='+encodeURIComponent(id('listing-query').value)));
            if (site!==current.siteId) return;
            listingResults = data.listings;
            renderListings();
            if (!listingResults.length) id('listing-results').textContent = 'No eligible listings match that search.';
        } catch (error) { if (site===current.siteId) id('listing-results').textContent = error.message; }
    }
    id('listing-search').addEventListener('click',searchListings);
    id('listing-query').addEventListener('keydown',event=>{
        if(event.key==='Enter'){ event.preventDefault(); searchListings(); }
    });
    form.addEventListener('submit', async event=>{
        event.preventDefault();
        if (!current.writable || saving || uploadCount) return;
        const website = {};
        const branding = {};
        for (const [key,value] of new FormData(form)) (brandingFields.has(key)?branding:website)[key] = value;
        const customization = {
            team:collection('team'),media:collection('media'),highlights:collection('highlights'),
            sections:usesTemplateOrder?[]:sectionOrder,featuredListings:featured.map(row=>row.ListingKey)
        };
        saving = true;
        updateBusy();
        id('edit-fields').disabled = true;
        status.textContent = 'Saving website…';
        try {
            await request(url(),{method:'PUT',headers:{'Content-Type':'application/json'},body:JSON.stringify({website,branding,customization})});
            dirty = false;
            status.textContent = 'Website saved.';
            await preview().catch(()=>{});
        } catch (error) { status.textContent = error.message; }
        finally {saving = false;id('edit-fields').disabled = false;updateBusy();}
    });
})();
`;
