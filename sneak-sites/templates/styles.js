export const templateStyles = `
*{box-sizing:border-box}
body{margin:0;background:var(--page,#faf9f6);color:var(--ink,#182822);font:1rem/1.6 'DM Sans',system-ui,sans-serif;overflow-wrap:anywhere}
h1,h2,h3,p{margin:0}
h1,h2,h3{font-family:var(--heading,'Manrope',system-ui,sans-serif);line-height:1.08}
h1{font-size:clamp(2.5rem,5.7vw,5.65rem);letter-spacing:-.045em}
h2{font-size:clamp(1.9rem,3.5vw,3.35rem);letter-spacing:-.035em}
h3{font-size:clamp(1.15rem,1.8vw,1.5rem);letter-spacing:-.02em}
img{display:block;width:100%;object-fit:cover}
a{color:inherit}
button,input,textarea{font:inherit}
a:focus-visible,button:focus-visible,input:focus-visible,textarea:focus-visible{outline:3px solid var(--accent);outline-offset:4px}
.wrap{width:min(100% - 3rem,1180px);margin-inline:auto}
.block{padding-block:clamp(2.6rem,6vw,6rem)}
.preview-banner{padding:.4rem 1rem;background:#f7e8c5;text-align:center;color:#352517;font-weight:700}
.skip{position:absolute;left:1rem;top:-100px;z-index:10;background:white;padding:.5rem}
.skip:focus{top:1rem}
.site-header{background:var(--page,#faf9f6);border-bottom:1px solid var(--rule,#d6dcd4)}
.mast{min-height:80px;display:flex;align-items:center;justify-content:space-between;gap:.8rem 1.7rem}
.brand{display:flex;align-items:center;gap:.65rem;flex-shrink:0;max-width:100%;text-decoration:none;line-height:1.15}
.brand small{display:block;margin-top:.3rem;font-size:.85rem}
.brand img,.brand-mark{width:44px;height:44px;flex:none}
.brand img{object-fit:contain}
.brand-mark{display:grid;place-items:center;background:var(--brand);color:white;font-weight:800;border-radius:var(--radius,4px)}
nav{display:flex;gap:.5rem clamp(.8rem,2vw,1.9rem);flex-wrap:wrap}
nav a{text-decoration:none;font-weight:700}
nav a:hover,nav a[aria-current]{text-decoration:underline;text-underline-offset:5px}
.button{display:inline-flex;align-items:center;justify-content:center;min-height:46px;padding:.65rem 1rem;background:var(--brand);color:#fff;border:1px solid var(--brand);border-radius:var(--radius,5px);font-weight:700;text-decoration:none;cursor:pointer}
.button:hover{filter:brightness(1.14)}
.button:disabled{opacity:.65;cursor:wait}
.button.outline{color:inherit;background:transparent;border-color:currentColor}
.actions{display:flex;flex-wrap:wrap;gap:.65rem;margin-top:1.1rem}
.subtle-link{font-weight:700;text-underline-offset:4px}
.hero-copy p,.interior h1+p,.agent p{max-width:55ch;margin-top:1rem;font-size:1.08rem}
.hero-copy{min-width:0}
.essential-hero{background:#edf0e8}
.essential-hero-grid,.broker-hero-grid{display:grid;grid-template-columns:minmax(0,1.04fr) minmax(0,.96fr);align-items:center;gap:clamp(1.2rem,4vw,4rem);padding-block:clamp(2.5rem,5vw,5rem)}
.essential-image img{aspect-ratio:1.14;border-radius:var(--radius)}
.home-search{margin-top:1.4rem;max-width:610px;color:var(--ink,#182822)}
.home-search label{display:block;margin-bottom:.4rem;font-size:.9rem;font-weight:700}
.search-input{display:flex;gap:.45rem}
.search-input input,.contact input,.contact textarea{width:100%;min-width:0;background:white;color:#13251e;border:1px solid #aab5ab;border-radius:var(--radius,5px);padding:.7rem .8rem}
.search-input .button{flex-shrink:0}
.section-heading{display:flex;gap:1rem;align-items:baseline;justify-content:space-between;margin-bottom:1.4rem}
.listing-grid,.community-grid,.service-grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:clamp(.8rem,2.5vw,1.65rem)}
.listing-card{overflow:hidden;background:#fff;border:1px solid var(--rule,#d6dcd4);border-radius:var(--radius,5px)}
.listing-link{display:block;text-decoration:none}
.listing-link:hover h3{text-decoration:underline;text-underline-offset:3px}
.listing-photo{position:relative;aspect-ratio:1.6;background:#e5e9e0}
.listing-photo img{height:100%}
.listing-photo span{position:absolute;left:.8rem;top:.8rem;background:#fff;color:#162a22;font-size:.9rem;font-weight:700;padding:.3rem .55rem}
.listing-copy{padding:.85rem 1rem}
.price{display:block;font-size:1.22rem;font-weight:800}
.listing-copy h3{font-size:1.04rem;margin:.2rem 0}
.listing-copy p{font-size:.95rem}
.listing-copy .facts{margin-top:.3rem}
.attribution{border-top:1px solid var(--rule,#d6dcd4);padding:.65rem 1rem;font-size:.875rem;color:#465850}
.community-section{background:var(--surface,#e9ede4)}
.community{display:flex;flex-direction:column;text-decoration:none;background:#fff;overflow:hidden;border-radius:var(--radius,5px)}
.community img{aspect-ratio:1.65}
.community>div{padding:.9rem}
.community p{margin-top:.35rem}
.community:hover h3{text-decoration:underline;text-underline-offset:4px}
.agent{display:flex;align-items:center;gap:clamp(1.3rem,5vw,5rem)}
.agent img{width:min(42%,450px);aspect-ratio:1.17;border-radius:var(--radius,5px)}
.website-copy,.agent p{white-space:pre-line}
.website-card-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,250px),1fr));gap:1.2rem}
.website-card{margin:0;background:#fff;border:1px solid var(--rule,#d6dcd4);border-radius:var(--radius,5px);overflow:hidden}
.website-card img,.website-card iframe,.website-card video{width:100%;aspect-ratio:16/10;object-fit:cover;display:block;border:0;background:#152721}
.website-card>div,.website-card figcaption{padding:1rem}
.website-card h3+p,.website-highlight h2+p{margin-top:.6rem}
.website-highlight{display:flex;align-items:center;gap:clamp(1rem,4vw,3rem)}
.website-highlight img{width:min(42%,450px);aspect-ratio:1.45;border-radius:var(--radius,5px)}
.website-highlight .button{margin-top:.85rem}
.interior{min-height:280px}
.interior .section-heading{margin-bottom:1.6rem}
.idx-region{margin-top:1.5rem}
.idx-region p{margin-bottom:.7rem}
.contact{display:grid;grid-template-columns:1fr 1.2fr;align-items:start;gap:clamp(1rem,5vw,4rem)}
.contact form{border:1px solid var(--rule,#d6dcd4);background:white;border-radius:var(--radius,5px);padding:clamp(1rem,3vw,2rem)}
.contact-fields{display:grid;grid-template-columns:1fr 1fr;gap:.75rem}
.contact-fields label{font-weight:700}
.contact-fields label span{font-weight:400}
.contact-fields input,.contact-fields textarea{display:block;margin-top:.3rem}
.contact-fields .wide{grid-column:1/-1}
.contact form button{margin-top:1rem}
.contact [role=status]{min-height:1.2rem;margin-top:.45rem}
footer{background:var(--footer,#18362d);color:#fff;padding:2.2rem 0 1rem}
.footer{display:grid;grid-template-columns:1.65fr 1fr 1.2fr;gap:1rem 2rem}
.footer p,.footer a{display:block;margin-top:.4rem;overflow-wrap:anywhere}
.fineprint{display:flex;justify-content:space-between;gap:.5rem 1rem;flex-wrap:wrap;border-top:1px solid #ffffff55;margin-top:1.4rem;padding-top:.8rem;font-size:.875rem}
.theme-essential{--radius:10px;--page:#f9faf5;--ink:#172c25;--surface:#e9eee4;--footer:#19382f}
.theme-coastal{--heading:'Instrument Serif',Georgia,serif;--page:#f8f5ed;--ink:#162d35;--surface:#e8eeeb;--footer:#16333a;--radius:0px}
.theme-coastal h1,.theme-coastal h2,.theme-coastal h3{font-weight:400;letter-spacing:-.025em}
.theme-coastal .brand strong{font-family:var(--heading);font-weight:400;font-size:1.6rem}
.coastal-hero{position:relative;isolation:isolate;display:grid;align-items:end;min-height:480px;background:#16343d;color:white}
.coastal-hero>img{position:absolute;inset:0;height:100%;z-index:-2}
.coastal-hero.with-photo::before{content:"";position:absolute;inset:0;z-index:-1;background:linear-gradient(90deg,#10272be0,#10272b55 75%),linear-gradient(0deg,#10272b70,transparent 65%)}
.coastal-hero .hero-copy{max-width:710px;padding:4.5rem 0 5.5rem}
.coastal-hero .button:not(.outline){background:#f8f4e7;color:#152e35;border-color:#f8f4e7}
.coastal-search{position:relative;margin-top:-1.7rem;z-index:1}
.coastal-search .home-search{max-width:760px;border:1px solid #bac9c6;background:#fff;margin:0 auto 1.4rem;padding:.8rem 1rem}
.theme-coastal .community{position:relative;justify-content:flex-end;min-height:220px;background:#21464f;color:#fff;isolation:isolate}
.theme-coastal .community img{position:absolute;inset:0;height:100%;z-index:-2}
.theme-coastal .community::before{content:"";position:absolute;inset:0;z-index:-1;background:linear-gradient(0deg,#10292aee,transparent 82%)}
.theme-coastal .community>div{padding:1.15rem}
.theme-coastal .community h3{font-size:1.9rem}
.theme-coastal .listing-copy h3{font-family:'DM Sans',sans-serif;font-weight:700}
.theme-brokerage{--page:#f8f9fb;--ink:#172b41;--surface:#edf1f5;--footer:#172b41;--rule:#d5dce5;--radius:3px}
.theme-brokerage .site-header{box-shadow:inset 0 4px var(--brand)}
.broker-hero{background:#172b41;color:white}
.broker-hero-grid{grid-template-columns:repeat(2,minmax(0,1fr))}
.broker-image img{aspect-ratio:1.5}
.broker-hero .home-search{color:white}
.broker-hero .button{background:#fff;border-color:#fff;color:#172b41}
.services h2{margin-bottom:1.2rem}
.service-grid article{background:white;border:1px solid var(--rule);border-top:4px solid var(--accent);padding:1.1rem}
.service-grid p{margin:.5rem 0}
@media(max-width:850px){
.mast{flex-wrap:wrap;padding-block:.75rem}
.nav-action{display:none}
nav{gap:.4rem 1rem}
.essential-hero-grid,.broker-hero-grid{gap:1.3rem}
.listing-grid,.community-grid,.service-grid{grid-template-columns:repeat(2,minmax(0,1fr))}
}
@media(max-width:560px){
.wrap{width:calc(100% - 2rem)}
.mast nav{width:100%}
nav a{padding:.15rem 0}
.essential-hero-grid,.broker-hero-grid,.contact,.footer{grid-template-columns:minmax(0,1fr)}
.essential-image img,.broker-image img{aspect-ratio:1.7}
.coastal-hero{min-height:400px}
.coastal-hero .hero-copy{padding:3rem 0 4rem}
.listing-grid,.community-grid,.service-grid{grid-template-columns:1fr}
.section-heading{align-items:flex-start;flex-direction:column;gap:.4rem}
.agent,.website-highlight{flex-direction:column;align-items:flex-start}
.agent img,.website-highlight img{width:100%}
.contact-fields{grid-template-columns:1fr}
}
@media(max-width:360px){.search-input{flex-direction:column}.search-input .button{align-self:flex-start}}
`;
