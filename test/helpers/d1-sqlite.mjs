/** Minimal D1 stand-in over the sqlite3 CLI for tests: prepare/bind/all/first/run/batch. */
import { execFileSync } from 'node:child_process';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { sqlLiteral } from '../../market-history/history.js';

export function hasSqlite() {
    try { execFileSync('sqlite3', ['--version']); return true; } catch { return false; }
}

export function d1(file) {
    const exec = sql => {
        const out = execFileSync('sqlite3', ['-json', file, sql]).toString().trim();
        return out ? JSON.parse(out) : [];
    };
    const stmt = (sql, params = []) => ({
        sql, params,
        bind: (...p) => stmt(sql, p),
        text() { let i = 0; return sql.replace(/\?/g, () => sqlLiteral(this.params[i++])); },
        async all() { return { results: exec(this.text()) }; },
        async first() { return exec(this.text())[0] || null; },
        async run() { exec(this.text()); return { success: true }; },
    });
    return {
        file,
        exec,
        prepare: sql => stmt(sql),
        async batch(list) { exec(`BEGIN;\n${list.map(s => s.text() + ';').join('\n')}\nCOMMIT;`); return []; },
    };
}

export function freshDb(...sqlFiles) {
    const file = join(mkdtempSync(join(tmpdir(), 'd1-')), 'db.sqlite');
    for (const f of sqlFiles) execFileSync('sqlite3', [file, `.read ${f}`]);
    return d1(file);
}
