#!/usr/bin/env node
// On-demand cobalt launcher: starts the API only for the duration of a command,
// then shuts it down. No long-running services.
//
//   cobalt <url...> [options]   download directly to disk
//   cobalt ui [--no-open]       open the web UI; Ctrl-C stops everything

import { spawn, spawnSync } from "node:child_process";
import { createServer } from "node:net";
import { createServer as createHttpServer } from "node:http";
import { createWriteStream, existsSync, statSync, accessSync, chmodSync, constants } from "node:fs";
import { createRequire } from "node:module";
import { mkdir, readFile, rm } from "node:fs/promises";
import { join, resolve, dirname, extname, normalize, sep } from "node:path";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { fileURLToPath } from "node:url";

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const API_DIR = join(ROOT, "api");
const WEB_BUILD = join(ROOT, "web", "build");
// the URL the web build was compiled with (WEB_DEFAULT_API); rewritten at serve time
const BAKED_API = "http://localhost:9000/";
const UI_PORT = 4173;
// Upstream defaults to IOS, whose media URLs YouTube now often rejects (403).
// VISIONOS (youtubei.js >= 18.1) gets through for most videos; see imputnet/cobalt#1581.
// An explicit CUSTOM_INNERTUBE_CLIENT in the environment always wins.
const DEFAULT_YT_CLIENT = process.env.CUSTOM_INNERTUBE_CLIENT || "VISIONOS";
const FALLBACK_YT_CLIENT = "IOS";

const HELP = `usage:
  cobalt <url...> [options]    download media to disk
  cobalt ui [--no-open]        launch the web UI (Ctrl-C to stop)

options:
  -o, --out <dir>              output directory (default: current directory)
  -a, --audio                  audio only
  -m, --mute                   video without audio
  -q, --quality <q>            max|4320|2160|1440|1080|720|480|360|240|144 (default 1080)
  -f, --audio-format <fmt>     best|mp3|ogg|wav|opus (default mp3)
  -b, --audio-bitrate <kbps>   320|256|128|96|64|8 (default 128)
  -c, --codec <codec>          youtube codec: h264|av1|vp9 (default h264)
      --container <c>          youtube container: auto|mp4|webm|mkv
      --subs <lang>            subtitle language (ISO 639-1)
      --filename <style>       classic|pretty|basic|nerdy (default basic)
      --no-metadata            don't embed title/artist metadata
  -v, --verbose                show API server logs
  -h, --help                   show this help`;

function die(msg, code = 1) {
    console.error(`cobalt: ${msg}`);
    process.exit(code);
}

function parseArgs(argv) {
    const opts = { urls: [], body: {}, out: process.cwd(), verbose: false, open: true };
    const takes = (i) => {
        if (i + 1 >= argv.length) die(`${argv[i]} needs a value`);
        return argv[i + 1];
    };
    for (let i = 0; i < argv.length; i++) {
        const a = argv[i];
        switch (a) {
            case "-h": case "--help": console.log(HELP); process.exit(0);
            case "-o": case "--out": opts.out = resolve(takes(i)); i++; break;
            case "-a": case "--audio": opts.body.downloadMode = "audio"; break;
            case "-m": case "--mute": opts.body.downloadMode = "mute"; break;
            case "-q": case "--quality": opts.body.videoQuality = takes(i); i++; break;
            case "-f": case "--audio-format": opts.body.audioFormat = takes(i); i++; break;
            case "-b": case "--audio-bitrate": opts.body.audioBitrate = takes(i); i++; break;
            case "-c": case "--codec": opts.body.youtubeVideoCodec = takes(i); i++; break;
            case "--container": opts.body.youtubeVideoContainer = takes(i); i++; break;
            case "--subs": opts.body.subtitleLang = takes(i); i++; break;
            case "--filename": opts.body.filenameStyle = takes(i); i++; break;
            case "--no-metadata": opts.body.disableMetadata = true; break;
            case "--no-open": opts.open = false; break;
            case "-v": case "--verbose": opts.verbose = true; break;
            default:
                if (a.startsWith("-")) die(`unknown option ${a}\n\n${HELP}`);
                opts.urls.push(a);
        }
    }
    return opts;
}

function freePort() {
    return new Promise((res, rej) => {
        const s = createServer();
        s.unref();
        s.on("error", rej);
        s.listen(0, "127.0.0.1", () => {
            const { port } = s.address();
            s.close(() => res(port));
        });
    });
}

// A broken ffmpeg-static binary fails quietly inside the API: missing +x crashes
// it with EACCES, and a truncated download (interrupted install) gets SIGKILLed
// by macOS, so tunnels just return HTTP 500. Check before starting.
function ensureFfmpegWorks() {
    let bin;
    try {
        bin = createRequire(join(API_DIR, "package.json"))("ffmpeg-static");
    } catch {
        return;
    }
    if (!bin || !existsSync(bin)) return;
    const runs = () => spawnSync(bin, ["-version"], { stdio: "ignore" }).status === 0;
    if (runs()) return;
    try {
        accessSync(bin, constants.X_OK);
    } catch {
        chmodSync(bin, statSync(bin).mode | 0o111);
    }
    if (!runs()) {
        die(`bundled ffmpeg won't run (likely a truncated download). re-fetch it with:\n` +
            `  rm "${bin}" && (cd "${dirname(bin)}" && node install.js)`);
    }
}

async function startApi({ verbose, client = DEFAULT_YT_CLIENT }) {
    if (!existsSync(join(API_DIR, "node_modules"))) {
        die(`dependencies missing; run \`pnpm install\` in ${ROOT}`);
    }
    ensureFfmpegWorks();
    const port = await freePort();
    const url = `http://localhost:${port}/`;
    const child = spawn(process.execPath, ["src/cobalt"], {
        cwd: API_DIR,
        env: {
            ...process.env,
            API_URL: url,
            API_PORT: String(port),
            API_LISTEN_ADDRESS: "127.0.0.1",
            CORS_WILDCARD: "1",
            NODE_NO_WARNINGS: "1",
            CUSTOM_INNERTUBE_CLIENT: client,
        },
        stdio: ["ignore", "pipe", "pipe"],
    });

    let log = "";
    const collect = (chunk) => {
        if (verbose) process.stderr.write(chunk);
        else log += chunk;
    };
    child.stdout.on("data", collect);
    child.stderr.on("data", collect);

    let exited = false;
    child.on("exit", () => { exited = true; });

    const stop = () => { if (!exited) child.kill("SIGTERM"); };
    process.on("exit", stop);

    const deadline = Date.now() + 30_000;
    while (Date.now() < deadline) {
        if (exited) die(`API failed to start:\n${log}`);
        try {
            const r = await fetch(url);
            if (r.ok) return { url, stop };
        } catch {}
        await new Promise((r) => setTimeout(r, 150));
    }
    stop();
    die(`API did not become ready in 30s:\n${log}`);
}

function safeName(name) {
    return name.replace(/[/\\?%*:|"<>\x00-\x1f]/g, "_").trim() || "download";
}

function uniquePath(dir, name) {
    let p = join(dir, name);
    if (!existsSync(p)) return p;
    const ext = extname(name);
    const base = name.slice(0, name.length - ext.length);
    for (let i = 1; ; i++) {
        p = join(dir, `${base} (${i})${ext}`);
        if (!existsSync(p)) return p;
    }
}

function filenameFromResponse(res, fallback) {
    const cd = res.headers.get("content-disposition") || "";
    const star = cd.match(/filename\*=UTF-8''([^;]+)/i);
    if (star) return decodeURIComponent(star[1]);
    const plain = cd.match(/filename="?([^";]+)"?/i);
    if (plain) return plain[1];
    return fallback;
}

async function downloadTo(url, dir, name) {
    const res = await fetch(url);
    if (!res.ok || !res.body) throw new Error(`HTTP ${res.status} fetching ${name || url}`);
    const file = uniquePath(dir, safeName(name || filenameFromResponse(res, "download")));
    const total = Number(res.headers.get("content-length")) || 0;
    let done = 0;
    const tty = process.stderr.isTTY;
    const label = file.split(sep).pop();
    const progress = () => {
        if (!tty) return;
        const mb = (done / 1048576).toFixed(1);
        const pct = total ? ` ${Math.floor((done / total) * 100)}%` : "";
        process.stderr.write(`\r\x1b[K  ${label}  ${mb} MB${pct}`);
    };
    const body = Readable.fromWeb(res.body);
    body.on("data", (c) => { done += c.length; progress(); });
    try {
        await pipeline(body, createWriteStream(file));
        if (done === 0) throw new Error(`empty response for ${label}`);
    } catch (e) {
        await rm(file, { force: true }); // don't leave empty/partial files behind
        throw e;
    } finally {
        if (tty) process.stderr.write("\r\x1b[K");
    }
    return file;
}

async function downloadOne(api, link, opts) {
    const r = await fetch(api, {
        method: "POST",
        headers: { Accept: "application/json", "Content-Type": "application/json" },
        body: JSON.stringify({ ...opts.body, url: link }),
    });
    const data = await r.json().catch(() => ({ status: "error", error: { code: `http ${r.status}` } }));

    switch (data.status) {
        case "tunnel":
        case "redirect":
            return [await downloadTo(data.url, opts.out, data.filename)];
        case "picker": {
            const files = [];
            for (const [i, item] of data.picker.entries()) {
                const ext = item.type === "photo" ? ".jpg" : item.type === "gif" ? ".gif" : ".mp4";
                files.push(await downloadTo(item.url, opts.out, item.filename || `item_${i + 1}${ext}`));
            }
            if (data.audio) files.push(await downloadTo(data.audio, opts.out, data.audioFilename));
            return files;
        }
        case "local-processing":
            throw new Error("API asked for local processing, which the CLI doesn't support; try `cobalt ui`");
        case "error": {
            const ctx = data.error?.context ? ` ${JSON.stringify(data.error.context)}` : "";
            throw new Error(`${data.error?.code ?? "unknown error"}${ctx}`);
        }
        default:
            throw new Error(`unexpected response: ${JSON.stringify(data)}`);
    }
}

const isYouTube = (link) => /(^|\.|\/\/)(youtube\.com|youtu\.be)\//i.test(link);
const describe = (e) => `${e.message}${e.cause ? ` (${e.cause.code || e.cause.message})` : ""}`;

async function runBatch(links, opts, client) {
    const { url: api, stop } = await startApi({ ...opts, client });
    const failures = [];
    try {
        for (const link of links) {
            try {
                const files = await downloadOne(api, link, opts);
                for (const f of files) console.log(f);
            } catch (e) {
                failures.push({ link, error: e });
            }
        }
    } finally {
        stop();
    }
    return failures;
}

async function cmdDownload(opts) {
    await mkdir(opts.out, { recursive: true });
    let failures = await runBatch(opts.urls, opts, DEFAULT_YT_CLIENT);

    // VISIONOS gets past most YouTube media 403s but doesn't cover everything
    // (e.g. made-for-kids videos). Give failed YouTube links one more try on
    // upstream's default client, unless the user picked a client themselves.
    const retry = failures.filter((f) => isYouTube(f.link));
    if (retry.length && !process.env.CUSTOM_INNERTUBE_CLIENT) {
        if (opts.verbose) console.error(`cobalt: retrying ${retry.length} YouTube link(s) with the ${FALLBACK_YT_CLIENT} client`);
        const again = await runBatch(retry.map((f) => f.link), opts, FALLBACK_YT_CLIENT);
        const stillFailing = new Set(again.map((f) => f.link));
        failures = failures.filter((f) => !isYouTube(f.link) || stillFailing.has(f.link));
    }

    for (const { link, error } of failures) console.error(`cobalt: ${link}: ${describe(error)}`);
    process.exit(failures.length ? 1 : 0);
}

const MIME = {
    ".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8",
    ".mjs": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8",
    ".json": "application/json", ".wasm": "application/wasm", ".svg": "image/svg+xml",
    ".png": "image/png", ".jpg": "image/jpeg", ".webp": "image/webp", ".ico": "image/x-icon",
    ".woff": "font/woff", ".woff2": "font/woff2", ".ttf": "font/ttf", ".txt": "text/plain",
    ".xml": "application/xml", ".map": "application/json",
};

function resolveStatic(pathname) {
    const rel = normalize(decodeURIComponent(pathname)).replace(/^([/\\])+/, "");
    const base = join(WEB_BUILD, rel);
    if (!base.startsWith(WEB_BUILD)) return null;
    for (const p of [base, `${base}.html`, join(base, "index.html")]) {
        if (existsSync(p) && statSync(p).isFile()) return p;
    }
    return null;
}

function listen(server, port) {
    return new Promise((res, rej) => {
        server.once("error", rej);
        server.listen(port, "127.0.0.1", () => { server.off("error", rej); res(server.address().port); });
    });
}

async function cmdUi(opts) {
    if (!existsSync(join(WEB_BUILD, "index.html"))) {
        die(`web UI not built; run \`WEB_DEFAULT_API=${BAKED_API} pnpm run build\` in ${join(ROOT, "web")}`);
    }
    const { url: api, stop } = await startApi(opts);

    const server = createHttpServer(async (req, res) => {
        const { pathname } = new URL(req.url, "http://x");
        const file = resolveStatic(pathname) ?? join(WEB_BUILD, "404.html");
        const ext = extname(file);
        res.setHeader("Cross-Origin-Opener-Policy", "same-origin");
        res.setHeader("Cross-Origin-Embedder-Policy", "require-corp");
        res.setHeader("Content-Type", MIME[ext] || "application/octet-stream");
        res.statusCode = file.endsWith("404.html") && !pathname.endsWith("404.html") ? 404 : 200;
        try {
            let buf = await readFile(file);
            if (ext === ".js" && buf.includes(BAKED_API)) {
                buf = Buffer.from(buf.toString("utf8").replaceAll(BAKED_API, api));
            }
            res.end(buf);
        } catch {
            res.statusCode = 500;
            res.end();
        }
    });

    // fixed port keeps the browser origin stable, so UI settings persist between runs
    let port;
    try {
        port = await listen(server, UI_PORT);
    } catch {
        port = await listen(server, 0);
        console.error(`cobalt: port ${UI_PORT} busy, using ${port} (UI settings won't carry over)`);
    }

    const uiUrl = `http://localhost:${port}/`;
    console.log(`cobalt UI: ${uiUrl}  (Ctrl-C to stop)`);
    if (opts.open) spawn("open", [uiUrl], { stdio: "ignore", detached: true }).unref();

    const shutdown = () => {
        server.close();
        stop();
        process.exit(0);
    };
    process.on("SIGINT", shutdown);
    process.on("SIGTERM", shutdown);
}

const argv = process.argv.slice(2);
if (argv[0] === "ui") {
    await cmdUi(parseArgs(argv.slice(1)));
} else {
    const opts = parseArgs(argv);
    if (!opts.urls.length) { console.log(HELP); process.exit(1); }
    await cmdDownload(opts);
}
