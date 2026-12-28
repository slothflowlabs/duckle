// Model suggestions for a source that publishes its list (GET /models in the
// Chat Completions shape). Every agent works through tools, so only models
// that take them are offered.

type Listed = { id?: unknown; supported_parameters?: unknown };

/** The ids of the models in a /models answer that can call tools, in order, each once. */
export function toolModelIds(answer: unknown): string[] {
    const data = (answer as { data?: unknown } | null)?.data;
    if (!Array.isArray(data)) return [];
    const ids = (data as (Listed | null)[])
        .filter(m => Array.isArray(m?.supported_parameters) && m.supported_parameters.includes('tools'))
        .map(m => m?.id)
        .filter((id): id is string => typeof id === 'string' && id !== '');
    return [...new Set(ids)];
}

/** Read a public model list. No key goes with it. */
export async function listToolModels(url: string): Promise<string[]> {
    const res = await fetch(url);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return toolModelIds(await res.json());
}
