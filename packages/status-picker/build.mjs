import { createServer } from 'node:http';
import { cp, mkdir, readFile, writeFile } from 'node:fs/promises';
import { stripTypeScriptTypes } from 'node:module';

const source = new URL('./', import.meta.url);
const motion = stripTypeScriptTypes(await readFile(new URL('motion-runtime.ts', source), 'utf8')).replace(/[ \t]+$/gm, '');
await writeFile(new URL('motion-runtime.js', source), '// Generated from motion-runtime.ts.\n' + motion);
if (process.argv.includes('--runtime')) {
  const runtime = new URL('../../runtime/components/StatusPicker/', source);
  await mkdir(runtime, { recursive: true });
  await Promise.all(['StatusPickerEngine.js', 'motion-runtime.js'].map(name => cp(new URL(name, source), new URL(name, runtime))));
}

if (process.argv.includes('--serve')) {
  const files = new Map([
    ['/', ['demo.html', 'text/html; charset=utf-8']],
    ['/StatusPickerEngine.js', ['StatusPickerEngine.js', 'text/javascript; charset=utf-8']],
    ['/motion-runtime.js', ['motion-runtime.js', 'text/javascript; charset=utf-8']],
  ]);
  const server = createServer(async (request, response) => {
    const file = files.get(new URL(request.url, 'http://localhost').pathname);
    if (!file) { response.writeHead(404).end(); return; }
    try {
      const body = await readFile(new URL(file[0], source));
      response.writeHead(200, { 'Content-Type': file[1] }).end(body);
    } catch { response.writeHead(500).end(); }
  });
  server.listen(0, '127.0.0.1', () => console.log(`http://127.0.0.1:${server.address().port}/`));
}
