import { WorkerEntrypoint } from 'cloudflare:workers';
import { sendTransactionalEmail } from '../sneak-shared/email-provider.js';
import { processOwnerNotifications } from '../sneak-shared/contacts.js';
export { default } from './worker.js';
/** Accessible only through a named service binding, never through public HTTP. */
export class OwnerNotifier extends WorkerEntrypoint {
 async dispatch(notificationId) {
  if (typeof notificationId !== 'string' || !/^(inquiry|signup)_[a-zA-Z0-9_-]{1,150}$/.test(notificationId)) return {invalid:true};
  return processOwnerNotifications({db:this.env.DB,env:this.env,notificationId});
 }
}

// Only the alert Worker can call this named service binding.
export class SavedSearchMailer extends WorkerEntrypoint {
 async send({ to, subject, html, text }) {
  if (typeof to !== 'string' || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(to) ||
      typeof subject !== 'string' || subject.length > 250 ||
      typeof html !== 'string' || html.length > 100000 || typeof text !== 'string' || text.length > 10000) {
   return { status: 'failed', errorCode: 'InvalidAlertMessage', provider: 'mailjet' };
  }
  return sendTransactionalEmail(this.env, { to, subject, html, text, customId: 'SNEAK-SEARCH-ALERT' });
 }
}
