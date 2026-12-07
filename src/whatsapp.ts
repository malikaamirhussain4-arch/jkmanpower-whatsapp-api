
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
