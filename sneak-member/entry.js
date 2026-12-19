import { WorkerEntrypoint } from 'cloudflare:workers';
import { sendTransactionalEmail } from '../sneak-shared/email-provider.js';
import { processOwnerNotifications } from '../sneak-shared/contacts.js';
export { default } from './worker.js';
/** Accessible only through a named service binding, never through public HTTP. */
export class OwnerNotifier extends WorkerEntrypoint {
 async dispatch(notificationId) {
  if (typeof notificationId !== 'string' || !/^(inquiry|signup)_[a-zA-Z0-9_-]{1,150}$/.test(notificationId)) return {invalid:true};
  const qaSite = this.env.SNEAK_ENV === 'staging' ? this.env.SNEAK_STAGING_QA_SITE : undefined;
  if (qaSite) {
   const notification = await this.env.DB.prepare(`SELECT n.id FROM sneak_owner_notifications n
     JOIN sneak_sites s ON s.id = n.site_id WHERE n.id = ? AND s.site_key = ?`).bind(notificationId,qaSite).first();
   if (!notification) return {skipped:true};
  }
  return processOwnerNotifications({db:this.env.DB,env:this.env,notificationId});
 }

 async sendStudioTestEmail({ siteKey, to, subject, html, text, fromName, replyTo }) {
  if (typeof to !== 'string' || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(to) ||
      typeof subject !== 'string' || subject.length > 250 ||
      typeof html !== 'string' || html.length > 200000) {
   return { success: false, status: 'failed', errorCode: 'InvalidStudioTestEmail' };
  }
  // Preserve the deployed Member binding's legacy settings for callers migrating to Sender.net.
  const useLegacyUrsulaMailer = this.env.SNEAK_ENV === 'production' && siteKey === 'ursula-weinkauff';
  const mailEnv = useLegacyUrsulaMailer ? {
   MAILJET_API_KEY: this.env.URSULA_STUDIO_MAILJET_API_KEY,
   MAILJET_SECRET_KEY: this.env.URSULA_STUDIO_MAILJET_SECRET_KEY
  } : this.env;
  const baseFrom = useLegacyUrsulaMailer
   ? 'Ursula@Focus-RealEstate.com'
   : this.env?.EMAIL_FROM || 'no-reply@ccorealtors.org';
  const match = String(baseFrom).match(/<([^>]+)>/);
  const senderEmail = match ? match[1].trim() : String(baseFrom).trim();
  const safeName = String(fromName || 'Ursula Weinkauff').replace(/[<>]/g, '').trim() || 'Ursula Weinkauff';
  return sendTransactionalEmail(mailEnv, {
   to,
   subject,
   html,
   text: typeof text === 'string' ? text.slice(0, 10000) : 'View this email in an HTML-capable email client.',
   from: `${safeName} <${senderEmail}>`,
   replyTo: replyTo || undefined,
   customId: 'SNEAK-EMAIL-STUDIO-TEST'
  });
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
