import { randomBytes } from 'node:crypto';
import { writeFileSync } from 'node:fs';
const file = process.argv[2];
if (!file) { console.error('usage: node gen-token.mjs <output-file>'); process.exit(2); }
writeFileSync(file, randomBytes(32).toString('hex'), { encoding: 'ascii', mode: 0o600 });
console.log('generated');
