export interface SseFrame {
    event: string | null;
    data: string;
}

/**
 * Read Server-Sent Events frames separated by blank lines from a fetch Response body.
 * Skips empty and malformed frames while honoring optional AbortSignal cancellation.
 */
export async function readSseStream(
    body: ReadableStream<Uint8Array>,
    onFrame: (frame: SseFrame) => void,
    signal?: AbortSignal,
): Promise<void> {
    const reader = body.getReader();
    const decoder = new TextDecoder();
    let buf = '';
    const onAbort = () => {
        void reader.cancel(signal?.reason).catch(() => {});
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    try {
        for (;;) {
            if (signal?.aborted) break;
            const { done, value } = await reader.read();
            if (done) break;
            buf += decoder.decode(value, { stream: true });
            let sep: number;
            while ((sep = buf.indexOf('\n\n')) >= 0) {
                const raw = buf.slice(0, sep);
                buf = buf.slice(sep + 2);
                let event: string | null = null;
                let data = '';
                for (const line of raw.split('\n')) {
                    if (line.startsWith('event:')) event = line.slice(6).trim();
                    else if (line.startsWith('data:')) data += line.slice(5).trim();
                }
                if (data) onFrame({ event, data });
            }
        }
    } finally {
        signal?.removeEventListener('abort', onAbort);
        reader.releaseLock();
    }
}
