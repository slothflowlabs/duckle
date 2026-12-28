import { describe, expect, it } from 'vitest';
import { initials, newAccountId } from './accounts';

describe('accounts helpers', () => {
    it('generates unique prefixed account IDs', () => {
        const a = newAccountId();
        const b = newAccountId();
        expect(a.startsWith('acc_')).toBe(true);
        expect(b.startsWith('acc_')).toBe(true);
        expect(a).not.toBe(b);
    });

    it('derives initials from display names', () => {
        expect(initials('Jane Doe')).toBe('JD');
        expect(initials('Alice')).toBe('AL');
        expect(initials('   ')).toBe('?');
    });
});
