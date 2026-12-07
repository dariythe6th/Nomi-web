import { cpSync, mkdirSync } from 'node:fs';

mkdirSync('dist', { recursive: true });
cpSync('public', 'dist', { recursive: true });
cpSync('shared', 'dist/shared', { recursive: true });
console.log('Cloudflare assets prepared in dist/');
