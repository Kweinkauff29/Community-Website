import { renderTemplate } from './base.js';

export const renderCoastalHome = options => renderTemplate('coastal', '/', options);
export const renderCoastalSearch = options => renderTemplate('coastal', '/search', options);
export const renderCoastalOpenHouses = options => renderTemplate('coastal', '/open-houses', options);
export const renderCoastalAbout = options => renderTemplate('coastal', '/about', options);
export const renderCoastalContact = options => renderTemplate('coastal', '/contact', options);
