# Sagaz Tasks — Releases & Guia de Sincronização (Cloudflare)

Este repositório contém **apenas os binários compilados (Releases)** do **Sagaz Tasks** (Windows, Android e Linux) e este guia passo a passo para configurar o seu próprio servidor de sincronização na Cloudflare (**gratuito**).

> **Privacidade:** O aplicativo **não vem com nenhum servidor pré-configurado**. Cada usuário (ou grupo) usa o seu próprio Cloudflare Worker + D1, e os dados das listas compartilhadas são criptografados **ponta a ponta (ChaCha20-Poly1305)** antes de saírem do seu dispositivo.

---

## Como criar seu próprio Relay Cloudflare (100% gratuito)

Você precisa apenas de uma conta gratuita em [dash.cloudflare.com](https://dash.cloudflare.com/).

### Passo 1 — Criar o banco de dados D1
1. No painel da Cloudflare, vá em **Storage & Databases → D1 SQL Database**.
2. Clique em **Create database**.
3. Dê um nome (ex.: `sagaz_relay_db`) e clique em **Create**.
   - *(A tabela e o índice são criados automaticamente pelo Worker na primeira requisição.)*

### Passo 2 — Criar o Worker
1. Vá em **Compute (Workers) → Workers & Pages**.
2. Clique em **Create → Create Worker**.
3. Dê um nome (ex.: `sagaz-relay`) e clique em **Deploy**.
4. Depois, clique em **Edit code**.
5. Apague todo o código inicial e cole o código abaixo:

```javascript
let schemaReady = false;
const BLOB_TTL_MS = 90 * 24 * 60 * 60 * 1000; // 90 dias
const MAX_BLOBS_PER_ROOM = 20;
const CLEANUP_SAMPLE_RATE = 0.05; // ~1 em cada 20 POSTs
const PULL_CHUNK_SIZE = 25;

function getDb(env) {
  if (env?.DB && typeof env.DB.prepare === "function") return env.DB;
  if (env?.SAGAZ_DB && typeof env.SAGAZ_DB.prepare === "function") return env.SAGAZ_DB;
  for (const key of Object.keys(env || {})) {
    const val = env[key];
    if (val && typeof val.prepare === "function") return val;
  }
  return null;
}

async function ensureSchema(db) {
  if (schemaReady) return;
  await db.prepare(`
    CREATE TABLE IF NOT EXISTS room_blobs (
      room_id TEXT NOT NULL,
      device_id TEXT NOT NULL,
      sent_at_ms INTEGER NOT NULL DEFAULT 0,
      server_ts INTEGER NOT NULL DEFAULT 0,
      ciphertext TEXT NOT NULL,
      PRIMARY KEY (room_id, device_id)
    )
  `).run();
  await db.prepare(`
    CREATE INDEX IF NOT EXISTS idx_room_blobs_room_ts
    ON room_blobs (room_id, server_ts)
  `).run();
  schemaReady = true;
}

function json(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: {
      "content-type": "application/json; charset=utf-8",
      "access-control-allow-origin": "*",
    },
  });
}

export default {
  async fetch(request, env) {
    try {
      if (request.method === "OPTIONS") {
        return new Response(null, {
          status: 204,
          headers: {
            "access-control-allow-origin": "*",
            "access-control-allow-methods": "GET, POST, OPTIONS",
            "access-control-allow-headers": "content-type",
          },
        });
      }

      const db = getDb(env);
      if (!db) {
        return json({ error: "D1 binding not found" }, 500);
      }

      await ensureSchema(db);
      const url = new URL(request.url);
      const path = url.pathname;

      // Batch Pull com filtro delta direto no SQL
      if (request.method === "POST" && path === "/rooms/pull") {
        const body = await request.json().catch(() => null);
        const reqRooms = Array.isArray(body?.rooms) ? body.rooms.slice(0, 200) : [];
        if (reqRooms.length === 0) return json({ rooms: {} });

        const queries = [];
        const seen = new Set();
        for (const item of reqRooms) {
          if (typeof item?.roomId === "string" && item.roomId.length > 0 && !seen.has(item.roomId)) {
            seen.add(item.roomId);
            queries.push({ roomId: item.roomId, since: Math.max(0, Number(item.sinceMs) || 0) });
          }
        }
        if (queries.length === 0) return json({ rooms: {} });

        const rooms = {};
        for (let i = 0; i < queries.length; i += PULL_CHUNK_SIZE) {
          const chunk = queries.slice(i, i + PULL_CHUNK_SIZE);
          const whereClause = chunk.map(() => "(room_id = ? AND server_ts > ?)").join(" OR ");
          const params = [];
          for (const q of chunk) params.push(q.roomId, q.since);

          const { results } = await db.prepare(
            `SELECT room_id, device_id, sent_at_ms, server_ts, ciphertext
             FROM room_blobs
             WHERE ${whereClause}`
          ).bind(...params).all();

          for (const row of results || []) {
            if (!rooms[row.room_id]) rooms[row.room_id] = { blobs: {} };
            rooms[row.room_id].blobs[row.device_id] = {
              sentAtMs: Number(row.sent_at_ms) || 0,
              serverTs: Number(row.server_ts) || Number(row.sent_at_ms) || 0,
              ciphertext: row.ciphertext,
            };
          }
        }
        return json({ rooms });
      }

      // Rotas unitárias /room/:roomId
      const match = path.match(/^\/room\/([a-zA-Z0-9_-]+)$/);
      if (!match) return json({ error: "Not found" }, 404);
      const roomId = match[1];

      if (request.method === "GET") {
        const since = Math.max(0, Number(url.searchParams.get("since")) || 0);
        const { results } = await db.prepare(
          `SELECT device_id, sent_at_ms, server_ts, ciphertext
           FROM room_blobs
           WHERE room_id = ? AND server_ts > ?`
        ).bind(roomId, since).all();

        const blobs = {};
        for (const row of results || []) {
          blobs[row.device_id] = {
            sentAtMs: Number(row.sent_at_ms) || 0,
            serverTs: Number(row.server_ts) || Number(row.sent_at_ms) || 0,
            ciphertext: row.ciphertext,
          };
        }
        return json({ blobs });
      }

      if (request.method === "POST") {
        const body = await request.json().catch(() => null);
        if (!body?.deviceId || !body?.ciphertext) {
          return json({ error: "Invalid payload" }, 400);
        }
        const serverTs = Date.now();
        const sentAtMs = Number(body.sentAtMs) || serverTs;

        await db.prepare(
          `INSERT INTO room_blobs (room_id, device_id, sent_at_ms, server_ts, ciphertext)
           VALUES (?, ?, ?, ?, ?)
           ON CONFLICT(room_id, device_id) DO UPDATE SET
             sent_at_ms = excluded.sent_at_ms,
             server_ts = excluded.server_ts,
             ciphertext = excluded.ciphertext`
        ).bind(roomId, String(body.deviceId), sentAtMs, serverTs, String(body.ciphertext)).run();

        // Limpeza probabilística (~1 em 20 POSTs) fora do caminho quente
        if (Math.random() < CLEANUP_SAMPLE_RATE) {
          const cutoffTs = serverTs - BLOB_TTL_MS;
          await db.prepare(
            `DELETE FROM room_blobs
             WHERE room_id = ? AND server_ts > 0 AND server_ts < ?`
          ).bind(roomId, cutoffTs).run();

          await db.prepare(
            `DELETE FROM room_blobs
             WHERE room_id = ? AND device_id NOT IN (
               SELECT device_id FROM room_blobs
               WHERE room_id = ?
               ORDER BY server_ts DESC, device_id DESC
               LIMIT ?
             )`
          ).bind(roomId, roomId, MAX_BLOBS_PER_ROOM).run();
        }

        return json({ ok: true, serverTs });
      }

      return json({ error: "Method not allowed" }, 405);
    } catch (err) {
      return json({ error: String(err?.message || err) }, 500);
    }
  },
};
```

6. Clique em **Deploy**.

### Passo 3 — Ligar o banco D1 ao Worker (Binding)
1. Ainda na página do Worker, vá em **Settings → Bindings** (ou **Variables and Secrets**).
2. Clique em **Add → D1 database**.
3. Em **Variable name**, digite **`DB`**.
4. Selecione o banco **`sagaz_relay_db`** criado no Passo 1.
5. Clique em **Save / Deploy**.

### Passo 4 — Copiar a URL e configurar no Sagaz Tasks
1. Na página do Worker, copie a URL gerada (ex.: `https://sagaz-relay.seu-subdominio.workers.dev`).
2. Abra o **Sagaz Tasks** (Windows ou Android).
3. Vá em **Configurações → Geral → RELAY CLOUDFLARE (SEU PRÓPRIO SERVIDOR)**.
4. Cole a URL e clique em **Salvar**.
5. **Dica:** use o botão **Exportar JSON** para gerar `sagaz-relay.json` e envie esse arquivo para os seus outros dispositivos ou para quem vai compartilhar listas com você — basta clicar em **Importar JSON** neles!

---

## Como compartilhar uma lista
1. No aparelho que tem a lista: clique no nome da lista → **Sincronização Nuvem** → defina um **Código da sala** e uma **Senha**.
2. No outro aparelho (já configurado com o mesmo Relay): clique em **`+` → Entrar em compartilhada** e informe exatamente o mesmo código e senha.
