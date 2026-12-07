import makeWASocket, {
    AnyMessageContent,
    Browsers,
    DisconnectReason,
    fetchLatestWaWebVersion,
    makeCacheableSignalKeyStore,
    WASocket
} from 'baileys';
import { Boom } from '@hapi/boom';
import pino from 'pino';
import { usePersistentAuthState } from './auth-store.js';
import { TenancyConfig } from './config.js';
import { listSessionIds } from './db.js';
import { getSentMessage, storeSentMessage } from './message-store.js';
import { MediaAttachment } from './utils.js';
import { handleMessagesUpsert } from './webhook/webhook-store.js';

export type ConnectionStatus = 'connected' | 'connecting' | 'disconnected';
const logger = pino({ level: 'warn' });
type WebVersion = [number, number, number];

// Do not silently fall back to the known rejected rc13 bundled revision.
async function resolveWebVersion(): Promise<{version: WebVersion; source: string}> {
    const pinned = process.env.WA_WEB_VERSION?.trim();
    if (pinned) {
        if (!/^\d+\.\d+\.\d+$/.test(pinned)) {
            throw new Error('Invalid WA_WEB_VERSION: expected three numeric components');
        }
        const version = pinned.split('.').map(Number) as WebVersion;
        if (!version.every(n => Number.isSafeInteger(n) && n > 0)) {
            throw new Error('Invalid WA_WEB_VERSION');
        }
        return { version, source: 'environment' };
    }
    const live = await fetchLatestWaWebVersion({ signal: AbortSignal.timeout(10000) });
    if (!live.isLatest || !live.version.every(n => Number.isSafeInteger(n) && n > 0)) {
        throw new Error('Live WA Web version lookup failed; retrying without using the stale bundled version');
    }
    return { version: live.version, source: 'waweb' };
}

// Per-session retry cache survives socket reconnects.
class MsgRetryCache {
    private map = new Map<string, unknown>();
    get<T>(key: string): T | undefined { return this.map.get(key) as T | undefined; }
    set<T>(key: string, value: T): void { this.map.set(key, value); }
    del(key: string): void { this.map.delete(key); }
    flushAll(): void { this.map.clear(); }
}

export class WhatsAppSession {
    private sock: WASocket | null = null;
    private status: ConnectionStatus = 'disconnected';
    private currentQR: string | null = null;
    private stopped = false;
    private msgRetryCounterCache = new MsgRetryCache();
    private generation = 0;
    private starting = false;
    private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
    private failures = 0;

    constructor(readonly id: string) {}

    private clearReconnect(): void {
        if (this.reconnectTimer !== null) clearTimeout(this.reconnectTimer);
        this.reconnectTimer = null;
    }

    private scheduleReconnect(immediate = false): void {
        if (this.stopped || this.reconnectTimer !== null) return;
        const delay = immediate ? 0 : Math.min(300000, 30000 * Math.pow(2, Math.min(this.failures++, 4)));
        console.log(`[${this.id}] Next reconnect in ${delay / 1000}s`);
        this.reconnectTimer = setTimeout(() => {
            this.reconnectTimer = null;
            if (!this.stopped) void this.connect();
        }, delay);
    }

    async connect(): Promise<void> {
        if (this.stopped || this.starting || this.sock) return;
        this.clearReconnect();
        const generation = ++this.generation;
        this.starting = true;
        this.status = 'connecting';
        this.currentQR = null;
        try {
            const { version, source } = await resolveWebVersion();
            if (this.stopped || generation !== this.generation) return;
            console.log(`[${this.id}] WA Web version: ${version.join('.')} (source: ${source})`);
            const { state, saveCreds, removeAll } = usePersistentAuthState(this.id);
            const sock = makeWASocket({
                version,
                auth: {
                    creds: state.creds,
                    keys: makeCacheableSignalKeyStore(state.keys, logger)
                },
                browser: Browsers.ubuntu('Chrome'),
                logger,
                msgRetryCounterCache: this.msgRetryCounterCache,
                getMessage: async (key) => (key.id ? getSentMessage(this.id, key.id) : undefined)
            });
            this.sock = sock;
            sock.ev.on('creds.update', () => {
                if (!this.stopped && generation === this.generation && this.sock === sock) saveCreds();
            });
            sock.ev.on('connection.update', (update) => {
                if (this.stopped || generation !== this.generation || this.sock !== sock) return;
                const { connection, lastDisconnect, qr } = update;
                if (qr) {
                    this.currentQR = qr;
                    this.status = 'disconnected';
                    console.log(`[${this.id}] A new QR code is available. Open /${this.id}/qr to scan it.`);
                }
                if (connection === 'open') {
                    this.status = 'connected';
                    this.currentQR = null;
                    this.failures = 0;
                    console.log(`[${this.id}] WhatsApp connected`);
                }
                if (connection === 'close') {
                    const statusCode = (lastDisconnect?.error as Boom)?.output?.statusCode;
                    const loggedOut = statusCode === DisconnectReason.loggedOut;
                    this.sock = null;
                    this.status = 'disconnected';
                    this.currentQR = null;
                    console.log(`[${this.id}] Connection closed (code ${statusCode}), logged out: ${loggedOut}`);
                    if (loggedOut) {
                        try { removeAll(); } catch { console.warn(`[${this.id}] Credential cleanup failed; manual reset may be needed`); return; }
                        this.msgRetryCounterCache.flushAll();
                    }
                    this.scheduleReconnect(statusCode === DisconnectReason.restartRequired);
                }
            });
            sock.ev.on('messages.upsert', (upsert) => {
                if (this.stopped || generation !== this.generation || this.sock !== sock) return;
                if (upsert.type !== 'notify' && upsert.type !== 'append') return;
                handleMessagesUpsert(this.id, sock.user?.id, upsert);
            });
        } catch (error) {
            if (generation !== this.generation || this.stopped) return;
            const sock = this.sock;
            this.sock = null;
            this.status = 'disconnected';
            this.currentQR = null;
            try { sock?.end(new Error('initialization failed')); } catch { /* already closed */ }
            console.warn(`[${this.id}] Connection initialization failed: ${error instanceof Error ? error.message : 'unknown error'}`);
            this.scheduleReconnect();
        } finally {
            if (generation === this.generation) this.starting = false;
        }
    }

    getStatus(): { session: string; status: ConnectionStatus; user?: { id: string; name?: string } } {
        if (this.status === 'connected' && this.sock?.user) {
            return { session: this.id, status: this.status, user: { id: this.sock.user.id, name: this.sock.user.name } };
        }
        return { session: this.id, status: this.status };
    }

    getQR(): string | null { return this.currentQR; }

    async checkNumber(phone: string): Promise<{ exists: boolean; jid?: string }> {
        if (this.status !== 'connected' || !this.sock) throw new Error('not connected');
        const results = await this.sock.onWhatsApp(`${phone}@s.whatsapp.net`);
        const result = results?.[0];
        if (result?.exists) return { exists: true, jid: result.jid };
        return { exists: false };
    }

    private async sendAndStore(jid: string, content: AnyMessageContent): Promise<string | null> {
        const sock = this.sock;
        if (!sock || this.status !== 'connected') throw new Error('not connected');
        const sent = await sock.sendMessage(jid, content);
        if (sent?.key?.id && sent.message) storeSentMessage(this.id, sent.key.id, sent.message);
        return sent?.key?.id ?? null;
    }

    async sendTextMessage(phone: string, message: string): Promise<{ messageId: string | null }> {
        const { exists, jid } = await this.checkNumber(phone);
        if (!exists || !jid) throw new Error('number not registered on WhatsApp');
        return { messageId: await this.sendAndStore(jid, { text: message }) };
    }

    async sendMediaMessage(phone: string, media: MediaAttachment, caption = ''): Promise<{ messageId: string | null }> {
        const { exists, jid } = await this.checkNumber(phone);
        if (!exists || !jid) throw new Error('number not registered on WhatsApp');
        const url = { url: media.url };
        switch (media.kind) {
            case 'image': return { messageId: await this.sendAndStore(jid, { image: url, caption }) };
            case 'video': return { messageId: await this.sendAndStore(jid, { video: url, caption }) };
            case 'audio': return { messageId: await this.sendAndStore(jid, { audio: url, mimetype: media.mimetype }) };
            default: return { messageId: await this.sendAndStore(jid, {
                document: url, mimetype: media.mimetype, fileName: media.filename, caption
            }) };
        }
    }

    // Detach the previous socket before closing it so stale events cannot reconnect.
    private detach(): WASocket | null {
        this.stopped = true;
        ++this.generation;
        this.starting = false;
        this.clearReconnect();
        const sock = this.sock;
        this.sock = null;
        this.status = 'disconnected';
        this.currentQR = null;
        return sock;
    }

    restartSocket(): void {
        const sock = this.detach();
        try { sock?.end(new Error('restart')); } catch { /* already closed */ }
        this.failures = 0;
        this.stopped = false;
        void this.connect();
    }

    async restart(): Promise<void> {
        const sock = this.detach();
        try { sock?.end(new Error('restart')); } catch { /* already closed */ }
        usePersistentAuthState(this.id).removeAll();
        this.msgRetryCounterCache.flushAll();
        this.failures = 0;
        this.stopped = false;
        await this.connect();
    }

    async logout(): Promise<void> {
        const sock = this.detach();
        try { await sock?.logout(); } catch { /* still clear local credentials */ }
        usePersistentAuthState(this.id).removeAll();
        this.msgRetryCounterCache.flushAll();
    }
}

const sessions = new Map<string, WhatsAppSession>();

export function getOrCreateSession(id: string): WhatsAppSession {
    let session = sessions.get(id);
    if (!session) {
        session = new WhatsAppSession(id);
        sessions.set(id, session);
        void session.connect();
    }
    return session;
}

export function getSessions(): WhatsAppSession[] { return [...sessions.values()]; }
export function removeSession(id: string): void { sessions.delete(id); }

export function restoreSessions(config: TenancyConfig): void {
    if (config.mode === 'single') {
        console.log(`[${config.defaultSession}] Preparing the default session...`);
        getOrCreateSession(config.defaultSession);
        return;
    }
    for (const id of listSessionIds()) {
        console.log(`[${id}] Restoring session from the database...`);
        getOrCreateSession(id);
    }
}
