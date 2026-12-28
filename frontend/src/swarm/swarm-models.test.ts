import { afterEach, describe, expect, it, vi } from 'vitest';
import { listToolModels, toolModelIds } from './swarm-models';

const answer = {
    object: 'list',
    data: [
        { id: 'anthropic/claude-sonnet-5.5', supported_parameters: ['tools', 'tool_choice', 'max_tokens'] },
        { id: 'openai/text-embedding-3-small', supported_parameters: ['dimensions'] },
        { id: 'deepseek/deepseek-v4-flash', supported_parameters: ['max_tokens', 'tools'] },
        { id: 'deepseek/deepseek-v4-flash', supported_parameters: ['tools'] },
        { id: 'no/parameters' },
        { supported_parameters: ['tools'] },
        null,
    ],
};

describe('swarm model suggestions', () => {
    afterEach(() => vi.unstubAllGlobals());

    it('offers only the models that call tools, each once', () => {
        expect(toolModelIds(answer)).toEqual(['anthropic/claude-sonnet-5.5', 'deepseek/deepseek-v4-flash']);
        expect(toolModelIds({ error: 'x' })).toEqual([]);
        expect(toolModelIds(null)).toEqual([]);
    });

    it('reads the public list without a key', async () => {
        const fetch = vi.fn(async (_url: string, _init?: RequestInit) => new Response(JSON.stringify(answer)));
        vi.stubGlobal('fetch', fetch);
        const url = 'https://api.trustedrouter.com/v1/models?output_modalities=text';
        expect(await listToolModels(url)).toHaveLength(2);
        expect(fetch.mock.calls).toEqual([[url]]);
    });

    it('reports a list that could not be read', async () => {
        vi.stubGlobal('fetch', async () => new Response('', { status: 503 }));
        await expect(listToolModels('https://x.test/models')).rejects.toThrow('HTTP 503');
    });
});
