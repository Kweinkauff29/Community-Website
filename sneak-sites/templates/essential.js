import { renderTemplate } from './base.js';

export const renderEssentialHome = options => renderTemplate('essential', '/', options);
export const renderEssentialSearch = options => renderTemplate('essential', '/search', options);
export const renderEssentialOpenHouses = options => renderTemplate('essential', '/open-houses', options);
export const renderEssentialAbout = options => renderTemplate('essential', '/about', options);
export const renderEssentialContact = options => renderTemplate('essential', '/contact', options);
