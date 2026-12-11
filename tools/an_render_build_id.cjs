#!/usr/bin/env node
// Ordinary browser load of the AN public-betting page to recover the
// current Next.js buildId after the JSON endpoint returns 404 for a
// rotated buildId. No stealth/evasion tricks: default headless Chrome,
// default user agent, one page load, hard deadline. Prints one JSON
// line: {ok:true, build_id, initial_status, final_path} or
// {ok:false, error, initial_status, final_path}.
const fs = require('node:fs');
const { chromium } = require('playwright-core');

const url = process.argv[2] || 'https://www.actionnetwork.com/nba/public-betting';
const timeoutMs = Math.max(5000, Number(process.argv[3] || 25000));
const deadline = Date.now() + timeoutMs;
const remaining = () => Math.max(0, deadline - Date.now());

function chromeExecutable() {
  const candidates = [
    process.env.AN_CHROME_EXECUTABLE,
    '/usr/bin/google-chrome',
    '/usr/bin/chromium',
    '/usr/bin/chromium-browser',
  ].filter(Boolean);
  return candidates.find((p) => fs.existsSync(p)) || null;
}

function emit(obj) {
  process.stdout.write(`${JSON.stringify(obj)}\n`);
}

async function main() {
let browser = null;
let initialStatus = null;
let finalPath = null;
try {
  const executablePath = chromeExecutable();
  if (!executablePath) {
    emit({ ok: false, error: 'chrome_not_found', initial_status: null, final_path: null });
    process.exitCode = 2;
    return;
  }
  browser = await chromium.launch({
    executablePath,
    headless: true,
    timeout: Math.min(10000, remaining()),
    args: ['--no-sandbox', '--disable-dev-shm-usage'],
  });
  const page = await browser.newPage();
  try {
    const response = await page.goto(url, {
      waitUntil: 'domcontentloaded',
      timeout: remaining(),
    });
    initialStatus = response ? response.status() : null;
  } catch (e) {
    // A challenge page can keep navigating after domcontentloaded; the
    // selector wait below is the real success criterion.
    if (remaining() <= 0) throw e;
  }
  await page.waitForSelector('#__NEXT_DATA__', {
    state: 'attached',
    timeout: remaining(),
  });
  try {
    const u = new URL(page.url());
    finalPath = `${u.origin}${u.pathname}`;
  } catch {
    finalPath = null;
  }
  const text = await page.$eval('#__NEXT_DATA__', (el) => el.textContent || '');
  const data = JSON.parse(text);
  const buildId = data && data.buildId;
  if (typeof buildId !== 'string' || !/^[A-Za-z0-9_-]{8,128}$/.test(buildId)) {
    emit({ ok: false, error: 'build_id_missing_or_bad', initial_status: initialStatus, final_path: finalPath });
    process.exitCode = 2;
    return;
  }
  emit({ ok: true, build_id: buildId, initial_status: initialStatus, final_path: finalPath });
} catch (e) {
  const msg = String((e && e.message) || e || 'render_failed');
  const error = /timeout/i.test(msg) ? 'render_timeout' : `render_failed:${msg.slice(0, 120)}`;
  emit({ ok: false, error, initial_status: initialStatus, final_path: finalPath });
  process.exitCode = 2;
} finally {
  if (browser) {
    await Promise.race([
      browser.close().catch(() => {}),
      new Promise((resolve) => { const t = setTimeout(resolve, 3000); t.unref(); }),
    ]);
  }
}
}
main().catch((e) => {
  emit({ ok: false, error: `render_failed:${String((e && e.message) || e).slice(0, 120)}`, initial_status: null, final_path: null });
  process.exitCode = 2;
});
