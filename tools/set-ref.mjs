// Safely set one ref in DSH's .credentials.yaml without touching records.
// Usage: node set-ref.mjs <credentials-file> <REF_NAME>   (value read from stdin)
import { readFileSync, writeFileSync, copyFileSync, existsSync, chmodSync } from 'node:fs';

const [file, name] = process.argv.slice(2);
if (!file || !name || !/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) {
  console.error('usage: node set-ref.mjs <credentials-file> <REF_NAME>');
  process.exit(2);
}
const value = readFileSync(0, 'utf8').trim();
if (!value) {
  console.error('empty token on stdin');
  process.exit(2);
}
let text = existsSync(file) ? readFileSync(file, 'utf8') : 'version: 1\nrecords: {}\nrefs: {}\n';
if (existsSync(file)) {
  const stamp = new Date().toISOString().replace(/[-:]/g, '').slice(0, 15);
  copyFileSync(file, `${file}.bak-sync-${stamp}`);
}
const lines = text.split(/\r?\n/);
const existing = lines.findIndex((line) => new RegExp(`^\\s*${name}\\s*:`).test(line));
if (existing >= 0) {
  const indent = /^(\s*)/.exec(lines[existing])?.[1] || '  ';
  lines[existing] = `${indent}${name}: ${value}`;
  text = lines.join('\n');
} else {
  const refsIndex = lines.findIndex((line) => /^refs:\s*$/.test(line));
  if (refsIndex >= 0) {
    lines.splice(refsIndex + 1, 0, `  ${name}: ${value}`);
    text = lines.join('\n');
  } else {
    text = `${text.replace(/\s+$/, '')}\nrefs:\n  ${name}: ${value}\n`;
  }
}
if (!text.endsWith('\n')) text += '\n';
writeFileSync(file, text, { mode: 0o600 });
try { chmodSync(file, 0o600); } catch { /* Windows */ }
console.log(`configured ${name} in ${file}`);
