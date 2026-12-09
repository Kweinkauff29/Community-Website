import { renderTemplate } from './base.js';

export const renderBrokerageHome = options => renderTemplate('brokerage', '/', options);
export const renderBrokerageSearch = options => renderTemplate('brokerage', '/search', options);
export const renderBrokerageOpenHouses = options => renderTemplate('brokerage', '/open-houses', options);
export const renderBrokerageAbout = options => renderTemplate('brokerage', '/about', options);
export const renderBrokerageContact = options => renderTemplate('brokerage', '/contact', options);
