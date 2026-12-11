import type { AddressInfo } from 'net';

import http from 'http';
import net from 'net';
import { afterEach, describe, expect, it } from 'vitest';

import { TunnelCluster } from './TunnelCluster.js';

// One second past the 30 s socket inactivity timeout.
const IDLE_MS = 31000;

const listen = (server: http.Server | net.Server): Promise<number> =>
  new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      resolve((server.address() as AddressInfo).port);
    });
  });

describe('TunnelCluster inactivity', () => {
  const cleanup: Array<() => void> = [];

  afterEach(() => {
    while (cleanup.length > 0) {
      cleanup.pop()!();
    }
  });

  // Starts a local HTTP server and a plain TCP server standing in for the
  // remote end, opens one tunnel connection between them, and resolves once
  // both sides of that connection are up.
  const openTunnel = async (handler: http.RequestListener) => {
    const local = http.createServer(handler);
    const localConnected = new Promise<void>((resolve) => {
      local.once('connection', () => resolve());
    });
    const localPort = await listen(local);

    const remote = net.createServer();
    const remoteSocket = new Promise<net.Socket>((resolve) => {
      remote.once('connection', resolve);
    });
    const remotePort = await listen(remote);

    const cluster = new TunnelCluster({
      localHost: '127.0.0.1',
      localPort,
      remoteHost: '127.0.0.1',
      remotePort,
    });
    cluster.on('error', () => {});
    cluster.open();

    const socket = await remoteSocket;
    await localConnected;

    cleanup.push(() => {
      socket.destroy();
      remote.close();
      local.closeAllConnections();
      local.close();
    });

    const startedAt = Date.now();
    let closedAfterMs: number | undefined;
    socket.once('close', () => {
      closedAfterMs = Date.now() - startedAt;
    });

    return { closedAfterMs: () => closedAfterMs, socket };
  };

  it(
    'keeps an idle tunnel connection open and usable after 30 seconds',
    async () => {
      const tunnel = await openTunnel((_req, res) => {
        res.end('still here');
      });

      await new Promise((resolve) => setTimeout(resolve, IDLE_MS));

      expect(tunnel.closedAfterMs(), 'tunnel connection closed while idle (ms)').toBeUndefined();

      const reply = new Promise<string>((resolve) => {
        let body = '';
        tunnel.socket.on('data', (chunk: Buffer) => {
          body += chunk.toString();
          if (body.includes('still here')) {
            resolve(body);
          }
        });
      });
      tunnel.socket.write('GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n');
      expect(await reply).toContain('still here');
    },
    IDLE_MS + 15000
  );

  it(
    'keeps a response stream open across a 30 second quiet gap',
    async () => {
      const tunnel = await openTunnel((_req, res) => {
        res.writeHead(200, { 'Content-Type': 'text/event-stream' });
        res.write('data: first\n\n');
        const later = setTimeout(() => {
          res.end('data: second\n\n');
        }, IDLE_MS);
        cleanup.push(() => clearTimeout(later));
      });

      let received = '';
      const finished = new Promise<void>((resolve) => {
        tunnel.socket.on('data', (chunk: Buffer) => {
          received += chunk.toString();
          if (received.includes('data: second')) {
            resolve();
          }
        });
        tunnel.socket.once('close', () => resolve());
      });
      tunnel.socket.write('GET /events HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n');
      await finished;

      expect(tunnel.closedAfterMs(), 'tunnel connection closed during the quiet gap (ms)').toBeUndefined();
      expect(received).toContain('data: first');
      expect(received).toContain('data: second');
    },
    IDLE_MS + 15000
  );
});
