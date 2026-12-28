import { describe, expect, it } from 'vitest';
import { PROVIDERS } from './SetupWizard';

// Dockerfile.web's ENTRYPOINT is `duckle-entrypoint duckle-runner web ...` in
// exec form, so words after the image are appended to the editor's arguments
// rather than run ("unknown web argument"), and an entrypoint of duckle-runner
// runs the server as root. Starting the server takes duckle-entrypoint as the
// entrypoint, handed the whole command.
const IMAGE = 'ghcr.io/slothflowlabs/duckle-web:';

describe('the Setup Wizard cloud commands', () => {
    for (const [id, provider] of Object.entries(PROVIDERS)) {
        if (!provider.command) continue;
        it(`${id} starts the server through duckle-entrypoint`, () => {
            const words = provider.command.replace(/\\\n/g, ' ').split(/\s+/).filter(Boolean);
            if (words[0] === 'docker') {
                const image = words.findIndex(w => w.startsWith(IMAGE));
                const entrypoint = words.indexOf('--entrypoint');
                expect(image, provider.command).toBeGreaterThan(-1);
                expect(entrypoint, provider.command).toBeGreaterThan(-1);
                expect(entrypoint).toBeLessThan(image);
                expect(words[entrypoint + 1]).toBe('duckle-entrypoint');
                expect(words.slice(image + 1, image + 3)).toEqual(['duckle-runner', 'serve']);
            } else {
                expect(words, provider.command).toContain('--container-command=duckle-entrypoint');
                const args = words
                    .filter(w => w.startsWith('--container-arg='))
                    .map(w => w.slice('--container-arg='.length));
                expect(args.slice(0, 2)).toEqual(['duckle-runner', 'serve']);
            }
        });
    }
});
