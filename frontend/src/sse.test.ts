import { describe, expect, it } from 'vitest';
import { readSseStream, type SseFrame } from './sse';

function streamOf(chunks: string[]): ReadableStream<Uint8Array> {
    const enc = new TextEncoder();
    return new ReadableStream({
        start(controller) {
            for (const c of chunks) controller.enqueue(enc.encode(c));
            controller.close();
        },
    });
}

describe('readSseStream', () => {
    it('parses chunked frames and event names', async () => {
        const frames: SseFrame[] = [];
        await readSseStream(
            streamOf(['data: {"a":1}\n', '\nevent: result\nda', 'ta: {"ok":true}\n\n']),
            (f) => frames.push(f),
        );
        expect(frames).toEqual([
            { event: null, data: '{"a":1}' },
            { event: 'result', data: '{"ok":true}' },
        ]);
    });

    it('stops when aborted', async () => {
        const ac = new AbortController();
        ac.abort();
        const frames: SseFrame[] = [];
        await readSseStream(streamOf(['data: {"a":1}\n\n']), (f) => frames.push(f), ac.signal);
        expect(frames).toEqual([]);
    });
});
