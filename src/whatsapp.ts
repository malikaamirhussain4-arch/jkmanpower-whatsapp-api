            if (generation !== this.generation || this.stopped) return;
            this.status = 'disconnected';
            this.currentQR = null;
            const sock = this.sock;
            this.sock = null;
            try { sock?.end(new Error('connection initialization failed')); } catch { /* already closed */ }
            console.warn(`[${this.id}] Connection initialization failed (${error instanceof Error ? error.name : 'unknown error'})`);
            this.scheduleRetry();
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
        if (this.status !== 'connected' || !this.sock) throw new Error('not connected');
        const sent = await this.sock.sendMessage(jid, content);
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
            default: return { messageId: await this.sendAndStore(jid, { document: url, mimetype: media.mimetype, fileName: media.filename, caption }) };
        }
    }

    restartSocket(): void {
        if (this.sock) this.sock.end(new Error('restart'));
        else if (!this.stopped && this.status !== 'connecting') { this.cancelRetry(); void this.connect(); }
    }

    async restart(): Promise<void> {
        this.stopped = true;
        ++this.generation;
        this.cancelRetry();
        try { this.sock?.end(new Error('restart')); } catch { /* already closed */ }
        this.sock = null;
        this.status = 'disconnected';
        this.currentQR = null;
        usePersistentAuthState(this.id).removeAll();
        this.msgRetryCounterCache.flushAll();
        this.failures = 0;
        this.stopped = false;
        await this.connect();
    }

    async logout(): Promise<void> {
        this.stopped = true;
        ++this.generation;
        this.cancelRetry();
        try { await this.sock?.logout(); } catch { /* already closed */ }
        this.sock = null;
        this.status = 'disconnected';
        this.currentQR = null;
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
