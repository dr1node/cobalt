import { fetch } from "undici";
import { Readable } from "node:stream";
import { closeRequest, getHeaders, pipe } from "./shared.js";
import { handleHlsPlaylist, isHlsResponse, probeInternalHLSTunnel } from "./internal-hls.js";

const CHUNK_SIZE = BigInt(8e6); // 8 MB
const YOUTUBE_CHUNK_SIZE = BigInt(1e6); // YouTube audio streams reject larger ranges.
const min = (a, b) => a < b ? a : b;

const serviceNeedsChunks = new Set(["youtube", "vk"]);

function parseContentRange(value) {
    const match = value?.match(/^bytes (\d+)-(\d+)\/(\d+)$/i);
    if (!match) return null;

    const start = BigInt(match[1]);
    const end = BigInt(match[2]);
    const size = BigInt(match[3]);
    if (start > end || end >= size) return null;

    return { start, end, size };
}

async function getContentInfo(url, headResponse, headers, dispatcher, signal) {
    const headSize = headResponse.status === 200
        ? BigInt(headResponse.headers.get('content-length') || '0')
        : 0n;

    if (headSize > 0n) {
        return {
            url: headResponse.url,
            size: headSize,
            contentType: headResponse.headers.get('content-type')
        };
    }

    const response = await fetch(url, {
        headers: { ...headers, Range: 'bytes=0-0', 'Accept-Encoding': 'identity' },
        method: 'GET',
        dispatcher,
        signal
    });

    const range = parseContentRange(response.headers.get('content-range'));
    const size = response.status === 206 && range?.start === 0n
        ? range.size
        : response.status === 200
            ? BigInt(response.headers.get('content-length') || '0')
            : 0n;

    await response.body?.cancel();
    return size > 0n
        ? {
            url: response.url,
            size,
            contentType: response.headers.get('content-type')
        }
        : null;
}

async function* readChunks(streamInfo, size) {
    let read = 0n, chunksSinceTransplant = 0, chunkSize = CHUNK_SIZE;
    while (read < size) {
        if (streamInfo.controller.signal.aborted) {
            throw new Error("controller aborted");
        }

        const chunk = await fetch(streamInfo.url, {
            headers: {
                ...getHeaders(streamInfo.service),
                Range: `bytes=${read}-${read + chunkSize - 1n}`,
                'Accept-Encoding': 'identity'
            },
            dispatcher: streamInfo.dispatcher,
            signal: streamInfo.controller.signal,
        });
        const body = chunk.body ? Readable.fromWeb(chunk.body) : null;

        const discardBody = () => {
            if (!body) return;
            body.on('error', () => {});
            body.destroy();
        };

        if (chunk.status === 403 && chunksSinceTransplant >= 3 && streamInfo.transplant) {
            chunksSinceTransplant = 0;
            discardBody();
            try {
                await streamInfo.transplant(streamInfo.dispatcher);
                continue;
            } catch {}
        }

        if (chunk.status === 403 && streamInfo.service === "youtube" && chunkSize > YOUTUBE_CHUNK_SIZE) {
            discardBody();
            chunkSize = YOUTUBE_CHUNK_SIZE;
            continue;
        }

        if (chunk.status !== 206) {
            discardBody();
            throw new Error(`upstream returned HTTP ${chunk.status}`);
        }

        chunksSinceTransplant++;

        const range = parseContentRange(chunk.headers.get('content-range'));
        const expected = min(chunkSize, size - read);
        const received = range && range.start === read && range.size === size
            ? range.end - range.start + 1n
            : 0n;
        const contentLength = chunk.headers.get('content-length');
        if (
            !received
            || received > expected
            || (contentLength && BigInt(contentLength) !== received)
            || !body
        ) {
            discardBody();
            throw new Error("upstream returned an invalid byte range");
        }

        let streamed = 0n;
        for await (const data of body) {
            streamed += BigInt(data.length);
            yield data;
        }

        if (streamed !== received) {
            throw new Error("upstream returned an incomplete byte range");
        }

        read += received;
    }
}

async function handleChunkedStream(streamInfo, res) {
    const { signal } = streamInfo.controller;
    const cleanup = () => (res.end(), closeRequest(streamInfo.controller));

    try {
        let req, attempts = 3;
        while (attempts--) {
            req = await fetch(streamInfo.url, {
                headers: getHeaders(streamInfo.service),
                method: 'HEAD',
                dispatcher: streamInfo.dispatcher,
                signal
            });

            streamInfo.url = req.url;
            if (req.status === 403 && streamInfo.transplant) {
                try {
                    await streamInfo.transplant(streamInfo.dispatcher);
                } catch {
                    break;
                }
            } else break;
        }

        const contentInfo = await getContentInfo(
            streamInfo.url,
            req,
            getHeaders(streamInfo.service),
            streamInfo.dispatcher,
            signal
        );

        if (!contentInfo) {
            res.status(502);
            return cleanup();
        }
        streamInfo.url = contentInfo.url;

        const generator = readChunks(streamInfo, contentInfo.size);

        const abortGenerator = () => {
            generator.return();
            signal.removeEventListener('abort', abortGenerator);
        }

        signal.addEventListener('abort', abortGenerator);

        const stream = Readable.from(generator);
        stream.on('error', (error) => {
            if (!signal.aborted) {
                console.error(
                    "internal chunked stream failed:",
                    error instanceof Error ? error.message : String(error)
                );
            }
            closeRequest(streamInfo.controller);
            if (res.headersSent) {
                res.destroy();
            } else {
                res.status(502);
                res.end();
            }
        });

        if (contentInfo.contentType) res.setHeader('content-type', contentInfo.contentType);
        res.setHeader('content-length', contentInfo.size.toString());

        pipe(stream, res, cleanup);
    } catch {
        if (!res.headersSent) res.status(502);
        cleanup();
    }
}

async function handleGenericStream(streamInfo, res) {
    const { signal } = streamInfo.controller;
    const cleanup = () => res.end();

    try {
        const fileResponse = await request(streamInfo.url, {
            headers: {
                ...Object.fromEntries(streamInfo.headers),
                host: undefined
            },
            dispatcher: streamInfo.dispatcher,
            signal,
            maxRedirections: 16
        });

        res.status(fileResponse.statusCode);
        fileResponse.body.on('error', () => {});

        const isHls = isHlsResponse(fileResponse, streamInfo);

        for (const [ name, value ] of Object.entries(fileResponse.headers)) {
            if (!isHls || name.toLowerCase() !== 'content-length') {
                res.setHeader(name, value);
            }
        }

        if (fileResponse.statusCode < 200 || fileResponse.statusCode > 299) {
            return cleanup();
        }

        if (isHls) {
            await handleHlsPlaylist(streamInfo, fileResponse, res);
        } else {
            pipe(fileResponse.body, res, cleanup);
        }
    } catch {
        closeRequest(streamInfo.controller);
        cleanup();
    }
}

export function internalStream(streamInfo, res) {
    if (streamInfo.headers) {
        streamInfo.headers.delete('icy-metadata');
    }

    if (serviceNeedsChunks.has(streamInfo.service) && !streamInfo.isHLS) {
        return handleChunkedStream(streamInfo, res);
    }

    return handleGenericStream(streamInfo, res);
}

export async function probeInternalTunnel(streamInfo) {
    try {
        const signal = AbortSignal.timeout(3000);
        const headers = {
            ...Object.fromEntries(streamInfo.headers || []),
            ...getHeaders(streamInfo.service)
        };
        delete headers.host;
        delete headers.range;

        if (streamInfo.isHLS) {
            return probeInternalHLSTunnel({
                ...streamInfo,
                signal,
                headers
            });
        }

        const response = await fetch(streamInfo.url, {
            method: 'HEAD',
            headers,
            dispatcher: streamInfo.dispatcher,
            signal
        });

        const contentInfo = await getContentInfo(
            streamInfo.url,
            response,
            headers,
            streamInfo.dispatcher,
            signal
        );
        return contentInfo ? Number(contentInfo.size) : undefined;
    } catch {}
}
